# Fluxel 设计文档

- 状态：演进中设计（与当前实现一致）
- 语言：[English](DESIGN.md) | 简体中文
- 范围：图语义、端口/节点模型、Key/Slot、内存与布局区域、Job/Lane 执行契约、调度器职责、模块边界与路线

## 1. 定位与原则

Fluxel 是一个以调度器为核心、面向实时/边缘异构执行资源的数据流框架，目标是让类型、生命周期、顺序、并行和传输都显式、可预测。

核心原则：

- **单源静态 DAG**：一次 Invocation 执行一张单入口、无环的图；不支持多源时间同步、图内环/反馈、运行时任意改图。
- **端口边语义**：边连接输出端口到输入端口；每个输入端口恰好一条入边，输出端口可以扇出。
- **Keyed 同步**：每份数据版本携带 `DataKey` 并绑定在 `Slot` 上；多输入节点等同一 key 的必需输入齐备后执行。
- **固定容量内存**：数据位于按 `Layout` 划分区域的 `SlotPool` 预分配槽位中；热路径不动态扩容。
- **异构显式化**：CPU 线程、GPU stream 和未来 NPU 队列通过统一 `Lane`/`Completion` 契约接入；跨位置拷贝必须显式。
- **不引入框架 Workspace**：单次执行临时状态与节点内部状态由开发者自己管理；框架只管理图数据的 Slot 生命周期。
- **无过度封装**：图、端口、节点模板保持精简；静态图本身是运行时数据，没有单独的编译/Plan 产物类型。

## 2. 当前实现状态

已实现：

- `common`：`Error`、`DropPolicy`、`RingBuffer<T>`、`BoundedQueue<T>`（含 `wait_for_item()`）、`DataKey`/`DataKeyHash`。
- `memory`：`ByteSpan`/`TypedSpan`、`Layout`/`layout_of<T>()`、`MemoryPool`/`HostMemoryPool`、`MemoryReservation`。
- `buffer`：`LayoutId`、`LayoutRegionSpec`、共享 `Slot`（key 元数据）、按 layout 区域管理的 `SlotPool`。
- `execution`：`JobId`、`TaskResult`、`TaskDescriptor`、`Completion`、`Job`、`JobPool`、`Lane`。
- `backend_cpu`：`CpuLane` 固定 worker 线程池；完成通知前释放准入计数并用 `notifying` 保证 `drain()` 等待通知完成。
- `graph`：端口模板、`Node` concept、静态 `Graph`（Source/节点/端口连接、校验、路由、类型化执行适配器）。
- `runtime`：单线程 `Scheduler`、`SchedulerInbox`、边队列、输入槽位、源提交、expected-key 对齐、fanout 路由、失败与停止清理；纯调度闭环与端到端测试已完成。

规划中：

- 观测/性能分析钩子、多 Lane 前端、控制与超时取消、动态图与异构后端；`benchmarks/` 提供可选 Release 基准程序。

## 3. 图语义与静态 Graph

`Graph` 同时承担图构建与最终只读产物，不区分单独的 IR/Plan/编译阶段：

```text
Graph
  └─ source<T>() → 唯一 Source 输出端口
  └─ add_node<T>(instance) → NodeHandle<T>
  └─ connect(out_port_handle, in_port_handle) → 端口边
  └─ build() → 校验并固化为定长数组
```

规则：

- 恰好一个 Source，没有输入、不产生 Job；
- 非 Source 节点至少一个输入端口；允许零输出（sink/动作节点）；
- 每个输入端口恰好一条入边；输出端口可扇出到多个下游输入端口；
- 所有节点从 Source 可达；图必须无环（Kahn 拓扑校验）；
- 连接两端端口类型与 layout 必须一致；
- 空布局 `Control` 端口用于逻辑依赖（Token 走普通端口边和 key 同步）；
- 构建完成后不可再修改；没有运行时改图。

`build()` 生成固定数组（`unique_ptr<T[]>`）：

- `NodeInfo[]`：每节点 `input_count`/`output_count`、输入端口 `layout + queue_depth`、输出端口 `layout + route_count + PortRef[]`、`TaskDescriptor`；
- `Source` 的 output layout 与路由 `PortRef[]`；
- 节点实例通过 type-erased owner 由 `Graph` 持有，`TaskDescriptor::node_state` 地址稳定；
- `PortRef { node, port }` 直接定位端口，无全局 `EdgeId`/`QueueId`/`InputPortId`/`slot_offset`；
- 没有独立 Plan/版本/编译器类型；节点/端口下标由构图顺序自动分配。

## 4. 端口与节点模板

端口声明：

```cpp
struct MyNode
{
    using Inputs  = fluxel::graph::Inputs<fluxel::graph::In<Frame, 2>,
                                          fluxel::graph::In<fluxel::graph::Control>>;
    using Outputs = fluxel::graph::Outputs<fluxel::graph::Out<Boxes>,
                                           fluxel::graph::Out<fluxel::graph::Control>>;

    fluxel::execution::TaskResult run(const Inputs& in, Outputs& out);
};
```

- `In<T, QueueDepth = 1>`：输入端口类型 + 目标端口边缓冲的默认深度；
- `Out<T>`：输出端口类型；输出端口本身不拥有队列，扇出时每条下游输入端口各有一个缓冲；
- `Inputs<...>` / `Outputs<...>`：模板参数个数即端口数量，顺序即内部端口下标；
- `PortTraits<T>::layout()` 默认调用 `memory::layout_of<T>()` 生成单块 `Layout`；`Control` 特化为空布局；
- 运行视图 `Inputs/Outputs::from_spans` 从 Slot 字节视图构造，`get<I>()` 做类型化读写与大小/对齐校验；
- 端口暂时不加名字；连接用 `NodeHandle<T>::in<I>()` / `out<I>()` 端口句柄，编译期校验下标和类型。

`Node` concept 检查：

- 类型具有 `Inputs` / `Outputs`，且分别是 `Inputs<...>` / `Outputs<...>`；
- 存在 `run(const Inputs&, Outputs&) -> execution::TaskResult`（允许 const 成员函数）。

节点实例是普通 callable/functor：

- 构造/配置/成员状态由开发者自己管理；框架只持有实例并生成 `TaskFn` 适配器调用 `run`；
- 默认单节点串行执行（同一节点同时只运行一个 key 的 Job），因此节点持久状态无需框架加锁；
- 默认不提供 per-key Workspace；临时变量放 `run()` 局部；跨激活状态由节点自己维护；
- 适配器从 Job 输入/输出 Slot 构造 `Inputs`/`Outputs`，捕获异常转 `TaskResult::fail`；
- 节点作者签名中不出现 key、JobId、Slot、ByteSpan 或执行上下文。

## 5. Key 与 Slot 语义

- `DataKey { uint64_t value }`：公开接口提供相等和哈希；单源自动分配保证 `value` 单调递增，调度器内部按 `value` 比较新旧 key。
- **单源自动 key**：Source 每次提交数据时，调度器分配下一个单调 `DataKey`；内部节点输出默认透传输入 key。
- **key 强绑定 Slot**：`Slot` 元数据保存 `DataKey` 与 `key_bound`；`bind_key()` 只能绑定一次，发布后不可变；槽位归还/复用时清空 key。
- `Job` 不保存 key；`PortEdgeBuffer`、节点输入槽位、Job 输入/输出绑定都只持有 Slot 句柄。
- 同 key 的输入在节点输入槽位汇合；不同 key 不混拼。
- 单源 FIFO 顺序即逻辑顺序；同一端口边队列内的顺序由 FIFO 决定；不同边之间不保证全局顺序。
- 不支持多源同步、key 变更规则、KeyScope、KeySeq；多源场景由上层合并为单源或拆分多个 Invocation。

## 6. 内存、Layout 与 SlotPool

```text
MemoryPool
  └─ reserve(bytes, alignment) -> MemoryReservation（move-only RAII slab）

SlotPool
  └─ LayoutId → LayoutRegion（Layout + capacity）
        ├─ 构造期从 MemoryPool 预留 slab（stride * capacity）
        ├─ SlotRecord[]：storage + DataKey + generation + refcount + in_use
        └─ 空闲栈 + 等待条件变量 + 统计
```

- `Layout { bytes, alignment, location }`：一个槽位是一块连续数据单元，不再有 `BufferSpec`/`SlotLayout` 命名 buffer；
- `layout_of<T>()` 对可平凡复制类型生成 `{sizeof(T), alignof(T), Host}`；特殊类型可显式提供 `Layout`；
- 空 `Layout{}` 表示零字节槽位（控制 Token 用），不预留 slab 但仍占槽位名额；
- `SlotPool` 按 layout 划分区域，不同 key、不同端口边、不同节点共享同一批槽位，不按 key 切分；
- **大开小用**：`capacity` 由预算决定，覆盖“端口边队列 + 节点输入槽位 + 在飞 Job 输入输出 + 扇出/慢消费者 + 余量”；例如同一 layout 出现在 5 个位置、每个队列深度 1，容量通常预留 10+；
- `Slot` 引用计数支持扇出共享；最后一个引用释放才归还区域、清空 key、推进 generation；
- 队列只保存 Slot 句柄，不另占 layout 存储；payload 始终在 Slot 区域中。

## 7. Job / Completion / Lane 执行契约

- **Job**：一次节点在某个 key 上的激活，由调度器在派发瞬间从 `JobPool` 实时获取并绑定本轮输入/输出 Slot 句柄，再提交 Lane；不存 key，不管理节点私有状态。
- 生命周期：`Ready → Running → Completed/Failed`，未执行可 `Canceled`；终态后由调度器处理输出、释放引用并回收到 `JobPool`。
- 失败时不发布输出；成功时输出 Slot 句柄按路由复制到下游端口边队列（扇出共享 payload/key）。
- **Completion**：内嵌在 Job 中的一次性结果信封；Lane 真实完成时填写时间戳与结果并通过 `CompletionSink::notify(Job*)` 通知调度器。
- **Lane / CpuLane**：非阻塞 `try_submit(Job*)`、`close()`、`drain()`；被接受 Job 恰好完成上报一次；通知后 Lane 不再访问 Job。`CpuLane` 用固定 worker 池执行同步任务，执行完成后先释放准入计数再通知，并用 `notifying` 计数保证 `drain()` 返回时通知已完成。Job 必须由调度器保持存活到完成事件处理完。

## 8. 调度器实现（纯调度部分已实现）

`runtime` 提供 `Scheduler` 与 `SchedulerInbox`，没有额外的 Config / SourceLease / 回调对象。调度器单线程持有全部运行时状态：

```text
Scheduler
  ├─ nodes_[NodeId]           紧凑节点表：id、TaskDescriptor、输入端口号数组、输出路由大表
  ├─ edges_[PortId]           每个输入端口一条定长环形边队列（包装 common::RingBuffer<Slot>）
  ├─ input_slots_[PortId]     每个输入端口一个 Slot 输入槽位
  ├─ expected_key_[NodeId]    每个节点当前期望 key（0 表示未初始化）
  ├─ active_job_[NodeId] / phase_[NodeId]  在途 Job 与阶段（Idle/WaitingLane/Running/Publishing）
  ├─ output_layouts_[OutPortId] 输出 Slot 的 LayoutId
  ├─ pending_sources_         待发布源提交的定长队列
  └─ SchedulerInbox           跨线程完成/源提交事件队列
```

- 全局输入端口号即边号，按节点顺序稠密分配；`edges_` 与 `input_slots_` 共用下标。输出端口独立稠密编号，路由表为扁平的“输出端口 → 目标输入端口数组”，支持 fanout。
- 所有定长运行时数组使用 `std::unique_ptr<T[]>`；跨节点引用存下标；`TaskDescriptor::node_state` 与 `Job*` 是现有接口要求的非拥有指针。
- **SchedulerInbox**：基于 `common::BoundedQueue<Event>` 的跨线程入口，事件分为完成（`Job*`）和源提交（`Slot`）；worker 只入队唤醒，源生产者通过 `commit_source()` 投递。总容量为完成上限加源容量，满时非阻塞拒绝；调度线程用 `try_pop()` 取事件，用 `wait_for_item()` 阻塞等待。
- **源提交**：`acquire_source_slot()` 从 `SlotPool` 申请源 layout 槽位并写入 payload，`commit_source()` 投递 inbox；调度线程分配单调 `DataKey`、`bind_key()`，待所有源目标边队列都有空位后一次性推入句柄（`pending_sources_` 保持提交顺序）。当前源写入 SlotPool 仍有一次拷贝，外部共享内存零拷贝入口未实现。
- **节点取数与 key 对齐**：仅节点 `Idle` 时从边队列队头取数进入输入槽位；节点 `WaitingLane/Running/Publishing` 时队首留在边队列。首次收数初始化 `expected_key`；相等则入槽；旧 key 丢弃；新 key 提升 `expected_key` 并释放该节点槽位中更旧的 Slot。
- **派发**：所有输入槽位就绪且 key 相同时，按输出端口依次申请输出 Slot 并绑定当前 key；用复用的 scratch 绑定数组从 `JobPool` 申请 Job；成功后清空输入槽位、`expected_key = key + 1`、进入 `WaitingLane` 并立即尝试 `lane.try_submit()`；提交成功后才 `mark_running()` 并转 `Running`。
- **完成与路由**：成功完成时，先检查该节点所有输出路由的目标边队列都有空位，再一次性把输出 Slot 句柄拷入目标队列（fanout 只增加引用计数、共享 payload）；任一目标满则进入 `Publishing` 等待重试；路由完成才 `mark_completed()`、回收 Job、清空 `active_job`。失败时 `mark_failed()` 并进入最小 fail-fast：停止派发、清理输入和边队列，等待在途 Job 完成并抑制输出。
- **停止**：`stop()` 幂等：停止源接入 -> `lane.close()` -> `lane.drain()` -> 处理残留完成事件（未派发 Job 置 `Canceled`，已运行 Job 抑制输出后回收）-> 释放全部边队列、输入槽位、待发布源与 Job。
- **驱动**：提供非阻塞 `pump()` 与 `run_until_idle()`；暂未实现后台调度线程、回调式完成处理和多 Lane 前端。

超时/取消职责分层（后续接入）：

- 调度器：调度级取消/超时（Invocation 停止、等待超时、运行中逻辑取消并抑制输出）；
- Lane/后端：能否真正中断执行（同步 CPU 任务不可抢占；异步后端可选 cancel）；
- 节点/上层：业务内部超时、反馈逻辑与何时取消的策略。

## 9. 观测与流式方向（规划中）

当前纯调度已实现；以下观测/性能钩子将在下一阶段接入调度流转点：

- **观测区**：独立于 `SlotPool` 的固定区域，按通道只保留最新摘要快照（双缓冲 + 版本/`KeyStamp`），外部读取无背压；payload 采样通过显式 Tap；历史事件走有界 Trace。
- **流式缓冲**：固定容量记录环，每条记录带 key/seq sidecar；消费者游标、溢出策略；仍在设计中，不进入当前 Slot 队列模型。
- **背压/丢弃**：SPSC 边队列先只提供非阻塞推入（满则拒绝新数据）；实时“最新值”用独立 Latest 双缓冲，无损背压由上层等待/重试实现。

## 10. 模块边界

| 模块 | 职责 |
|---|---|
| `common` | 错误、丢弃策略、环形缓冲、有界队列、`DataKey` |
| `memory` | byte/typed span、`Layout`/`layout_of`、内存池、预留句柄 |
| `buffer` | 共享 `Slot`（key 元数据）、按 layout 区域的 `SlotPool` |
| `execution` | Job、JobPool、Completion、Lane 契约、任务结果 |
| `backend_cpu` | CPU Lane 实现 |
| `graph` | 端口模板、Node concept、静态 `Graph` 构建/校验/路由/适配器 |
| `runtime` | 单线程调度器、SchedulerInbox、边队列、输入槽位、源提交、fanout 路由、失败/停止清理 |

依赖方向：`common`/`memory` 为基础；`buffer` 依赖 `memory`/`common`；`execution` 依赖 `buffer`/`memory`/`common`；`backend_cpu` 依赖 `execution`；`graph` 依赖 `memory`/`execution`/`common`；`runtime` 组合 `graph`/`buffer`/`execution`/后端。

## 11. 路线

1. **已完成**：基础原语、`DataKey` 与 Slot key 绑定、Job 去 key、`Layout`/`SlotPool` 重构、端口模板、Node concept、静态图、单线程调度器闭环与端到端测试。
2. **控制与异常**：完整队列满/背压策略、Invocation 级取消、deadline/超时。
3. **观测与性能分析**：Trace 事件环、错误记录、聚合统计、最新快照观测区/Tap；当前流转插入点已确定。
4. **Lane 前端与执行优化**：多 Lane 按能力/模式路由、批量提交/完成通知、静态线性链融合。
5. **动态化**：图定义编辑后重建新 Graph、多版本安全切换（控制面）。
6. **异构后端**：CUDA Lane（stream/event、pinned/device 内存、显式传输），后续 NPU。

## 12. 初版非目标

- 多源时间同步、图内环/反馈计算、运行时任意改图；
- 分布式执行、抢占、多 GPU 编排；
- 框架管理的动态尺寸 Workspace 或运行时端口/槽位扩容；
- 原地输入输出复用与隐式自动传输；
- 完整通用 DSP/GNU Radio 或 DL 编译器替代。

## 13. 许可证

MIT 许可证，见 [LICENSE](../LICENSE)。
