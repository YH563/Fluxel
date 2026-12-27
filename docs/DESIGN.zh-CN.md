# Fluxel 设计文档

- 状态：演进中设计（与当前早期原型一致）
- 语言：[English](DESIGN.md) | 简体中文
- 范围：图模型、Job/执行契约、内存/Slot 模型、key 语义、流式缓冲、调度器职责、模块边界与路线

## 1. 定位与原则

Fluxel 是一个以调度器为核心、面向异构执行资源的数据流运行时，目标是让类型、生命周期、并行、传输和同步都显式、可预测。

核心原则：

- **外部以图为主**：开发者声明处理节点、类型化输入输出端口、节点内部状态，以及连接端口的边。
- **隐藏底层传递语义**：Slot、SlotPool、环形缓冲内部结构、Job 存储和 Completion 细节属于框架内部。
- **静态规划优先**：端口布局、SlotClass、缓冲容量、Job 槽位和内存池在编译/初始化阶段确定，热路径不动态扩容。
- **Keyed 同步**：每份数据版本携带框架管理的 key；多输入节点只在同一 key 的必需输入全部就绪后运行。
- **异构显式化**：CPU 线程、CUDA stream 和未来 NPU 队列通过统一 Lane 契约接入；跨位置拷贝必须显式。
- **不隐藏拷贝和同步**：传输与跨 Lane 依赖必须可见、可统计。
- **不引入框架 Workspace**：单次执行临时状态由模块自行管理；框架只管理图数据的生命周期。

## 2. 当前实现状态

已实现：

- `common`：`Error`、`DropPolicy`、固定容量 `RingBuffer<T>`、线程安全 `BoundedQueue<T>`。
- `memory`：`ByteSpan`/`TypedSpan`、`BufferSpec`/`SlotLayout`、`MemoryPool`/`HostMemoryPool`、`MemoryReservation`。
- `buffer`：`SlotId`、`SlotClassId`、`SlotClassSpec`、共享 `Slot`、多 class `SlotPool`。
- `execution`：`JobKey`、`JobId`、`TaskResult`、`TaskDescriptor`、`Completion`、`Job`、`JobPool`、`Lane`。
- `backend_cpu`：`CpuLane` 固定 worker 线程池。

壳模块（后续实现）：

- `graph`：`TaskTemplate`、节点实例、端口、边、`ExecutionPlan`/`NodePlan`。
- `runtime`：单线程 `Scheduler`、JoinTable、派发/就绪队列、Completion inbox 与运行时门面。

## 3. 图模型（目标）

```text
TaskTemplate（静态模块类型）
  ├─ 输入端口：每个端口固定 schema/layout
  ├─ 输出端口：每个端口固定 schema/layout
  ├─ callable + 模块持久状态
  ├─ 并发策略（默认 Serialized，或 Reentrant）
  └─ Lane 能力/执行模式要求

NodeInstance
  ├─ 引用 TaskTemplate
  ├─ node_id 与配置
  └─ 构造一次的持久 callable/状态

Edge
  └─ 源节点/输出端口 -> 目标节点/输入端口
```

规则：

- 每个输入端口恰好一条入边；一个输出端口可以扇出到多个下游输入端口。
- 初版只支持 DAG；环在编译期被拒绝。
- 多输入节点按 key 汇合；所有必需输入端口都必须连接。
- 端口布局、元素/buffer 大小和容量都静态确定；变长数据必须在固定容量布局内表示（如长度字段），或使用固定大小流记录。
- 节点持久状态存放在 callable/functor/lambda 中，跨激活共享；默认 `Serialized` 策略保证每个节点同时只有一个在飞 Job，`Reentrant` 要求实现线程安全。
- `Graph::compile()` 校验端口兼容性、key 规则、Lane 能力和静态内存需求，生成不可变 `ExecutionPlan`。
- 每个 `NodePlan` 记录固定端口布局/SlotClass、输入输出路由、任务描述、并发 gate 和 key 转移规则。

## 4. Job 与执行契约

`Job` 是某个节点在某个 key 上的一次激活，同时也是交给 `Lane` 的执行单元。

```text
Job
  ├─ JobId、JobKey（输入 key）
  ├─ 由 NodePlan key 规则推导的输出 key
  ├─ NodePlan / TaskDescriptor 引用
  ├─ 输入 Slot 绑定（只读）
  ├─ 输出 Slot 绑定（单写者，成功后发布）
  ├─ 一次性 Completion
  └─ 最小生命周期状态、计时与错误/原因
```

Job 生命周期：

```text
在 JoinTable 等待时没有 Job
  Ready ──Lane 接受──> Running ──成功──> Completed
    │                        └──失败──> Failed
    └──取消/关闭/策略丢弃──> Canceled

终态 -> 调度器发布/清理资源 -> 回收 Job 槽位
```

要点：

- `Completed`、`Failed`、`Canceled` 是终态；只有调度器在处理 Completion 事件后修改生命周期状态。
- Job 位于固定容量 `JobPool` 中，地址稳定；调度器在终态处理后重置并复用槽位。无空闲 Job 时，新工作等待/反压。
- 成功时，调度器把输出 Slot 句柄路由到下游 JoinTable/缓冲，再释放 Job 自身的输入输出引用；扇出只读共享 Slot，下游引用保证存储存活。
- 失败时不发布未提交输出并释放；清理受影响 key 的下游待处理状态。
- 不再存在独立的 `TaskCall`、`WorkItem`、`DispatchRecord`、`JobSubmission`、`BoundedJobQueue` 语义层；Lane 直接消费 `Job*`，通过 `CompletionSink` 通知调度器。
- Job 不持有节点持久状态、框架 Workspace、原始内存视图或后端执行上下文。
- 未提交写入归 Job 所有；节点 callable 不得在执行完成后继续持有输入/输出视图。

### Lane 与任务接口

`Lane` 是后端扩展契约：

- 能力（CPU、CUDA、未来 NPU）、执行并发度、准入容量；
- 非阻塞 `try_submit(Job*)`、`close()`、`drain()`；
- 被接受的 Job 必须恰好通过 `Job::completion().fire(...)` + `CompletionSink::notify(Job*)` 上报一次完成；
- Lane 在通知完成后不得再访问 Job；
- 后端执行上下文（worker、stream、event、设备队列）归 Lane 所有。

`CpuLane` 使用固定 worker 线程池、只接受同步任务；worker 调用内部擦除任务入口，捕获返回/抛出的失败写入 `CompletionResult`、记录时间并通知调度器。

开发者侧任务接口：

```cpp
TaskResult run(const Inputs& in, Outputs& out);
```

- 签名中不出现 Workspace、key/id、ByteSpan、callable 上下文或执行上下文；
- 模块配置和持久状态保存在节点 callable/functor/lambda 中；
- 局部临时变量、scratch buffer 和异步资源生命周期由模块自行负责；
- 框架保证输入/输出 Slot 存储活到真实 Completion；
- 后端特有执行细节由后端适配层处理，不进入通用作者签名；
- 类型化接口适配将由图/TaskTemplate 层生成，callable/context 每个节点只保存一次，而不是每 Job 一次。

## 5. 内存、Slot 与静态生命周期

```text
MemoryPool
  └─ reserve(bytes, alignment) -> MemoryReservation（move-only RAII slab 句柄）

SlotPool
  └─ SlotClass（固定 SlotLayout + 固定 capacity）
        ├─ 向 MemoryPool 预留的独立 slab
        ├─ SlotRecord[] / 空闲栈 / generation / 等待者
        └─ Slot 句柄（共享引用计数访问）
```

- `SlotLayout` 描述单个槽位内固定命名 buffer 与对齐；`SlotPool` 校验每个 buffer 的 location 是否被 MemoryPool 支持。
- 一个 `SlotPool` 可管理多个 class；每个 class 有独立 slab 和容量，但共享同一个 `MemoryPool` 分配器。Slab 仅在构造期预留一次，并在池析构时归还。
- `Slot` 是可拷贝/移动的共享引用句柄；拷贝增加引用计数，移动转移所有权，最后一次释放归还槽位并推进 generation。
- Slot 的原始内存区域称为 **storage/存储区**（不再称为 Job Workspace）。Payload 同步不由 SlotPool 锁保证，而由单写者发布 + Completion/消费者进度约束。
- v1 禁止输入输出原地复用；跨位置传输使用显式节点/任务，不隐式拷贝。
- Host 内存已实现；Pinned/Device 位置和按 location 预留属于后续后端工作。

## 6. Key 语义

Key 是框架管理的数据版本标签，用于同步，不进入开发者 payload。

- 外部调用方提供初始 key；所有数据源从同一个初始 key 开始。
- 框架通过确定性 `KeyPolicy`（如单调递增 next key）负责 key 推进；源端从调度器获得 key，而不是自行硬编码。
- `NodePlan` 为每个节点/输出端口声明确定性 key 转移规则（默认透传）；创建 Job 时，调度器计算并记录 `input_key` 与 `output_key(s)`。
- 成功时，输出记录标注计算得到的输出 key；下游 Join/缓冲按该 key 消费。
- 多个 key 可以同时在飞；key 元数据附着在流式缓冲内的记录/窗口上，而不是整个缓冲区或全局单一 current key 上。
- 普通处理节点默认透传 key；需要改变 key 的节点必须显式声明规则，由编译/计划阶段校验汇合到同一节点的分支产生相同 key。
- 基础模型不需要独立 KeyTable：活跃 key 信息存于 Job 条目、JoinTable 条目和记录元数据中。若后续引入非单调 key 复用或严格 key 窗口，再增加内部索引。

## 7. 流式缓冲方向（规划中）

后续模块面对类型化读/写接口，而不是 Slot 内部结构：

```text
InputReader<T>
  available() / peek(range) / read(...) / consume(count)

OutputWriter<T>
  space() / reserve(count) / write(...) / commit(count)
```

- 缓冲区是计划初始化时分配的固定容量环形缓冲，运行期不扩容，也不提供动态尺寸框架内存。
- 一个缓冲包含多条记录/窗口；每条记录携带框架 sidecar 元数据（key、sequence/position、length、flags），开发者只面对类型化 payload。
- 读写接口隐藏 ring 回绕、Slot/ring 表示、消费者游标、引用计数与 key 对齐。
- 扇出消费者各自维护读进度；生产者覆盖数据前需等待消费者进度/Completion gate。
- 缓冲区可以跨多个 Job 存活；Job 持有某个 keyed 窗口的激活/租约视图，而不是整个缓冲区的所有权。
- 不同处理分支与 DL batching 可能需要 keyed window 或 key group；设计上预留 key 范围/集合能力，但不把 key 管理暴露给模块。
- 满/空策略（阻塞、丢弃、反压）按边/端口配置；实时场景依赖固定容量和明确的溢出策略。

## 8. 调度器职责（规划中）

调度器单线程持有调度状态：

- 协调固定 `JobPool`、`SlotPool`/缓冲可用性、JoinTable、就绪/等待队列、入口队列和 Completion inbox；
- 输入到达时写入 JoinTable `(node, key)`；当某 key 的全部必需端口齐备且资源可用时，获取 Job 和输出缓冲、计算输出 key、准备派发；
- 只有 Lane 能力/模式、容量、节点并发 gate 和依赖都满足时才派发；否则保持等待，并在事件到来时重试；
- Completion 通知后：定位 Job、写入终态、发布/提交或清理输出、更新下游 JoinTable/消费者、释放引用、回收 Job；
- 失败/取消：回滚未提交输出、清理受影响 key 的待处理状态、释放资源；
- 入口准入/丢弃策略在创建 Job 之前执行；被丢弃的输入不会产生 Job；
- 完成路径中不进行阻塞等待；资源不足转化为 JoinTable/就绪状态上的反压。

## 9. 模块边界

| 模块 | 职责 |
|---|---|
| `common` | 错误、丢弃策略、固定容量环形缓冲和有界队列模板 |
| `memory` | byte/typed span、静态布局、内存池、预留句柄 |
| `buffer` | 共享 Slot、SlotClass、SlotPool |
| `execution` | Job、JobPool、Completion、Lane 契约、类型化任务结果 |
| `backend_cpu` | CPU Lane 实现 |
| `graph` | 规划中的 TaskTemplate/Graph/ExecutionPlan |
| `runtime` | 规划中的 Scheduler/Runtime 门面 |

依赖方向：`common` 与 `memory` 是基础；`buffer` 基于 `memory`/`common`；`execution` 基于 `buffer`/`memory`/`common`；后端依赖 `execution`；`graph`/`runtime` 负责组合。接口位于 `api/<module>/<module>.hpp`，内部细节放在模块私有 include 与 `src/`。

## 10. 路线

1. **图与计划**：定义 `TaskTemplate`、节点实例、类型化端口、边、静态校验、`NodePlan`/`ExecutionPlan`。
2. **调度器核心**：固定 Job/Slot 表、JoinTable、入口处理、Completion inbox，打通最小 CpuLane 端到端流水线与测试。
3. **多输入/失败/反压**：keyed join、扇出、失败传播、资源等待、取消。
4. **流式缓冲**：固定容量环形缓冲、记录 key 元数据、类型化读写端口接口、消费者游标、显式溢出策略。
5. **异构后端**：CUDA Lane（stream/event、pinned/device 内存、显式传输），后续 NPU 适配器。
6. **可观测与代码生成**：可选 trace/metrics 模块，以及用于部署的 C++ 图导出。

## 11. 初版非目标

- 动态改图、抢占、分布式执行、多 GPU 编排。
- 框架管理的动态尺寸内存/Workspace 或运行时端口扩容。
- 原地输入输出复用与隐式自动传输。
- 完整通用 DSP/GNU Radio 替代或通用 DL 编译器；未来代码生成先面向静态计划与已知可组合算子。

## 12. 许可证

MIT 许可证，见 [LICENSE](../LICENSE)。
