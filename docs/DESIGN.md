# Fluxel 设计草案

- 状态：Draft
- 日期：2026-12-25
- 范围：M0/M1 的概念与边界、Slot/MemoryPool/Job/Lane 分层和实现路线

## 1. 定位

Fluxel 是一个以调度器为核心、面向异构执行资源的数据流任务框架，关注：

- 静态类型化的端口与数据流边
- 多输入/多输出的 keyed join
- 统一字节/span 内存管理与 Buffer 生命周期
- SlotPool/MemoryPool/Job/Lane 分离的资源与调度模型
- 显式拷贝、转换和同步

目标是让数据流任务的类型、生命周期、并行和拷贝代价清晰可见，并能在 CPU-only 核心上逐步扩展设备执行。

## 2. 逻辑数据流模型

### 2.1 任务、端口和边

```text
TaskTemplate
├─ id / name
├─ inputs:  [{port, schema, required}]
├─ outputs: [{port, schema}]
├─ slot_requirement: SlotLayout / WorkspaceSpec
└─ lane_requirement: capability（CPU/GPU/any）

Edge
├─ src_task, src_output_port
├─ dst_task, dst_input_port
└─ schema (由两端端口约束)
```

- 边表示数据流向，连接输出端口到输入端口
- 任务依赖由数据流边推导，不单独维护任务级依赖边
- 一个任务可有多个输入端口、多个输出端口
- 同一输出端口可以 fan-out 到多个下游（只读共享同一次数据版本）
- 多个输入构成 fan-in；任务必须等所有必需输入就绪
- 图必须无环；注册/构建阶段校验
- 每个输出端口/数据版本只能有一个生产者

### 2.2 图与运行时的边界

图是静态蓝图；Slot、Job、Lane 是运行时对象，不直接成为图上的 node 或 edge：

| 概念 | 作用 | 是否出现在静态图上 |
|---|---|---|
| Node（TaskTemplate） | 计算步骤、输入输出端口、Slot/Lane 需求 | 是 |
| Edge | 端口之间的类型化数据依赖和 Schema | 是 |
| Job | 某个 key 的一次图执行实例 | 否 |
| Slot / SlotLease | 准入名额 + 内存预留的运行时租约 | 否，通过需求挂在 Node/Job 上 |
| Lane | 执行 Node 实例的线程/CUDA stream/资源队列 | 否 |

Slot 不提交任务；任务由 Job/Queue/Scheduler 提交给 Lane。

### 2.3 运行期实例与 key

静态模板运行期实例化为：

```text
JobInstance(key)
  ├─ NodeInstance(node_id, key)
  ├─ SlotLease
  └─ state / timing / completion
```

沿边流动的数据 token：

```text
DataToken {
  key,
  buffer_handle,
  schema_id
}
```

规则：

- 任务实例 `(node, key)` 只有在所有必需输入端口都收到相同 `key` 的 token 后才 ready
- 不同 key 的输入不能拼给同一个任务实例
- 多输出任务的所有输出继承相同 key，在任务完成后原子发布
- key 示例：`job_id`、`window_id`、`frame_id`
- 缺输入/超时策略由任务模板声明，不能在热路径隐式混用旧数据

### 2.4 逻辑图与物理计划分离

- **逻辑图**：只表达数据从哪来、流向哪、任务间偏序
- **物理计划**：决定数据共享/视图/拷贝、Lane 分配、Slot 绑定、事件依赖
- 需要转换或迁移时，在逻辑边上物化显式 `ConversionTask`/`TransferTask`
- 拷贝和同步不隐藏在任务内部，才能统计和优化

## 3. 类型与内存模型

### 3.1 静态 Schema

```text
Schema
├─ dtype
├─ shape / count
├─ layout / stride（v1 先限制 contiguous）
└─ alignment
```

- Schema 在注册/规划阶段校验，不依赖每个元素的运行期 type tag
- 任务边界使用 `TypedSpan<T>` / `Span<const T>`
- 内存层只处理 `ByteSpan`、大小、对齐、位置和生命周期，不感知业务类型
- v1 使用手写 `SchemaOf<T>` traits

### 3.2 BufferVersion 与共享

- 每个任务输出新的不可变 `BufferVersion`
- 单写者、多只读读者；v1 禁止 in-place 写
- 相同 schema + 只读访问：多个消费者直接共享
- 兼容 view：零拷贝视图
- 不兼容 schema：显式转换任务
- 位置不匹配：显式迁移任务

多消费者按需求 `(location, layout, access)` 分组：同组只物化一次，组内共享。

### 3.3 Slot、MemoryPool 与生命周期

Slot 是任务与资源之间的逻辑绑定/准入单位，不负责实际内存分配；内存由 `MemoryPool` 管理。

```text
SlotPool / SlotLease
├─ 槽位准入名额（同时最多 N 个）
├─ SlotId{index, generation}
├─ 预留句柄（MemoryReservation，来自 MemoryPool）
├─ 可选视图 ByteSpan / TypedSpan<T>
└─ 统计与释放约定

MemoryPool
├─ 分配/复用/对齐/回收实际内存块
├─ 管理 Host / Pinned / Device 位置
└─ 不感知任务、图、Lane 语义

Job
├─ key
├─ SlotLease
├─ BufferVersion / BufferHandle
└─ 状态、耗时、Completion
```

职责边界：

- `SlotPool` 只管理槽位数量、空闲/占用、generation 与 `acquire/release`；不直接 `malloc/free`，不决定丢新/丢旧
- `MemoryPool` 管理实际内存块；可由 `SlotMemoryProvider` 根据 `SlotLayout` 预留/归还
- Slot 在获取时向 MemoryPool 申请 `MemoryReservation`（或固定分区块），并把内存视图交给 Job/Task 使用
- 准入需同时满足 Slot 名额与 MemoryPool 容量；任一失败都要回滚，不能留下半成功状态
- v1 先做同形状 slot 池（多个任务形状使用多个 pool），不实现任意 per-slot 异构布局
- `SlotLease` 为 move-only RAII；generation 防止旧句柄误操作新租约
- 每个 BufferVersion 有消费者引用计数
- 写完成前不能读；最后一个消费者完成后才能回收/复用
- 跨执行资源的“完成”必须是实际完成事件（`Completion`/event），而不是入队时间
- Slot 只有在所有 CPU/GPU 使用者真正完成后才能 release
- SlotPool 提供 `try_acquire`/`try_acquire_for`；`Block`/`DropNewest`/`DropOldest` 等策略放在上层 `JobQueue`/准入策略
- `SlotRelease` 表示归还槽位名额与内存预留，供后续 Job 复用，不是释放底层池或结束业务语义

寿命流程：

```text
try_acquire
  → 向 MemoryPool 预留 SlotLayout
  → 填数据 / 产生 BufferVersion
  → 提交 Job 到队列/Lane
  → 所有消费者与 GPU Completion 完成后
  → 归还 MemoryReservation
  → 释放 SlotLease
```

当前 `memory` 模块的接口约定：

- `BufferSpec{name, bytes, alignment, location}`；`SlotLayout` 构造时校验名字非空/唯一、大小 >0、对齐为 2 的幂，并计算各 buffer 偏移与总对齐大小。
- `MemoryPool` 抽象提供 `reserve(bytes, alignment)`、`supports(location)` 与统计；`HostMemoryPool` 使用对齐 `operator new/delete`，按 `(bytes, alignment)` 缓存复用已归还块。
- `MemoryReservation` 是 move-only RAII 预留句柄，析构/`reset()` 归还内存；`MemoryPool` 生命周期必须长于其所有 reservation。
- `SlotMemoryProvider` 绑定 `MemoryPool + SlotLayout`：构造时检查内存池是否支持各 buffer 的 `location`，`reserve()` 返回整块布局内存（空布局不分配）。
- `HostMemoryPool` 默认只支持 `MemoryLocation::Host`；Pinned/Device 留给 M4 后端扩展。

## 4. 运行时模型

### 4.1 Lane

```text
Lane {
  id,
  kind / capability,
  concurrency,
  execution context (thread / CUDA stream / plan / TRT context),
  submit(work_item),
  completion
}
```

- Lane 是执行资源，拥有执行上下文（线程、CUDA stream、cuFFT plan、TensorRT context 等），不拥有任务数据内存
- 任务只声明所需 Lane 能力，不直接操作线程或底层执行 API
- 同 Lane 容量满时，其他就绪任务等待
- 独占资源/Lane 容量为 1 时天然串行
- 不同 Lane 且资源允许时才可能真正并行
- Slot 与 Lane 分离：Slot 是内存/准入资源，Lane 是执行资源；一个 Job 的节点可以跨 Lane 执行，SlotLease 可贯穿多个 Lane，直到所有完成事件结束

### 4.2 Job 与队列

- `Job` 绑定 `key + SlotLease + NodeInstance 状态`；任务提交由 `Job`/`JobQueue`/调度器完成，不由 Slot 完成
- `BoundedJobQueue` 提供队列上限与丢弃策略：
  - `Block`
  - `DropNewest`
  - `DropOldest`
- 丢弃计数、队列等待时间属于队列/调度统计，不属于 SlotPool
- 调度器在“输入同 key 就绪 + 目标 Lane 有空位”时派发节点；Job 完成并确认所有消费者完成后释放资源

### 4.3 并行与串行

- DAG 中有向路径相连 → 强制串行
- DAG 中不可比 → 潜在并行
- Lane 容量、独占资源、内存上限不足 → 仍可能被调度为串行
- 静态分析可给出拓扑层级、关键路径、潜在并行集合
- 运行期按“输入同 key 就绪 + 目标 Lane 有空位”派发

### 4.4 同步与竞态规则

- 逻辑数据竞态：通过不可变版本、单写者/多只读读者、完成后的消费者计数消除
- 调度状态竞态：Slot/Job/Join 表由单所有者（单调度线程或 per-key shard）管理
- 跨 Lane 依赖：使用事件/完成 token，不依赖时间假设
- GPU 异步完成：使用 `Completion`/event 通知，完成前不得复用 Slot 内存
- 消费方只在真正需要数据时等待，不使用全局同步

## 5. 核心不变量

1. 多输入必须同 key 才启动
2. Buffer 只在最后一个消费者完成后回收
3. 同一时刻只有一个写者，读者只读共享
4. 拷贝、转换和同步显式化，可统计、可优化
5. SlotPool 只做准入/租约，MemoryPool 管理内存，Lane 管理执行；Slot 不直接分配内存、不提交任务
6. Slot 只有等所有 CPU/GPU 使用者实际完成后才能 release
7. 丢新/丢旧/阻塞等策略位于队列/准入层，不进入 SlotPool 核心

## 6. v1 边界

包含：

- 静态 DAG 模板与端口/边注册校验
- Job/Task 实例与 keyed join
- 不可变 BufferHandle/ByteSpan/TypedSpan、消费者引用计数
- 通用内存基础设施：`BufferSpec`、`SlotLayout`、`MemoryPool`、`SlotMemoryProvider`、`MemoryReservation`
- 通用槽位基础设施：`SlotId`、`SlotLease`、`SlotPool`、`SlotPoolStats`
- `BoundedJobQueue`/`DropPolicy`、`Job`、CPU Lane（线程池/固定容量）
- 基础指标（队列等待、拷贝/转换计数、同步等待、Slot 使用率、端到端延迟）
- 确定性测试：缺输入不启动、key 不混用、fan-in/fan-out、生命周期、Lane 串行/并行、Slot 耗尽与回滚

暂不包含：

- 具体设备后端、设备位置迁移、事件级异步（接口预留）
- layout/stride 与零拷贝 view 规则扩展
- in-place、liveness 复用、复杂内存规划
- 动态分支/DAG 修改、抢占、优先级调度
- 分布式、多 GPU、跨进程

待定：

- 缺输入/超时的处理方式
- 结果队列满时策略与保序要求
- 条件分支/Selector 节点的图表示（WindowJob 第一版用复合节点）

## 7. 模块和公开接口边界

```text
common  <- graph
common  <- memory
graph, memory, common <- runtime
```

| 模块 | 职责 | 不负责 |
|---|---|---|
| `common` | 基础类型、ID、Status、通用工具 | 内存分配、调度、图校验 |
| `memory` | ByteSpan/TypedSpan、BufferSpec/SlotLayout、MemoryPool、MemoryReservation、SlotMemoryProvider | 任务状态、Lane、图 |
| `graph` | Node/TaskTemplate、端口/边、Schema、静态校验与规划 | 线程/流/内存分配 |
| `runtime` | SlotPool/SlotLease、JobQueue/DropPolicy、Job、Lane/CpuLane、Completion、Scheduler | 图拓扑定义、具体设备算子 |

- 每个模块只有 `api/<module>/<module>.hpp` 一个公开接口头（如 `api/common/common.hpp`）
- `src/` 下的实现与内部头不跨模块暴露
- 依赖方向固定为 `common → graph/memory → runtime`，不允许反向依赖
- `SlotPool` 通过 `SlotMemoryProvider`/MemoryPool 获取内存，不反向侵入 MemoryPool 内部

## 8. WindowJob 映射示例

Jetson WindowJob 是 Fluxel 的第一批外部使用场景，窗口/模型逻辑留在应用层：

### 8.1 v1：复合节点 + Job 级 Slot

```text
[WindowSource] --IQWindow--> [WindowInference] --Classification--> [ResultSink]
```

- `WindowInference` 是复合 Node，内部执行 Router → IQCNN/ResNet-STFT
- 节点声明 `SlotLayout`（IQ 输入、STFT 功率谱、ResNet 输入图像等）
- 每个 `window_id` 创建一个 Job + 一个 SlotLease
- 推理 Lane 执行 Job；结果拷贝到 host 后，确认 GPU/消费者完成再释放 SlotLease

### 8.2 后续：显式 Router + Selector + 专家节点

```text
[WindowSource] --IQWindow--> [Router]
                                  │
                                  ├─RoutedWindow--> [Selector]
                                                       ├─IQWindow--> [IQCnn]
                                                       └─StftWindow--> [StftResNet]

[IQCnn] --Classification------> [ResultSink]
[StftResNet] --Classification--> [ResultSink]
```

- `Router` 输出 `RoutedWindow{WindowRef, RouteDecision}`，保留窗口数据引用
- `Selector` 为条件分发节点，零拷贝转发到 `IQCnn` 或 `StftResNet` 其中一个输出端口
- 这属于动态分支能力，v1 先不实现；复合节点方案先验证 Slot/Job/Lane 基础设施

### 8.3 应用层与库的边界

```text
WindowJobPipeline（Jetson 应用层）
  ├─ Fluxel::memory::MemoryPool / SlotLayout
  ├─ Fluxel::runtime::SlotPool / SlotLease / JobQueue / Lane / Completion
  ├─ InferenceWorkflow（Router / IQCNN / ResNet-STFT）
  └─ CudaStftExecutor / TensorRT adapters
```

Fluxel 不包含 `InferenceWindowResult`、ResNet/IQCNN、TensorRT 或具体窗口长度；Jetson 不重新实现 SlotPool/MemoryPool/队列丢弃策略。

## 9. 实现路线

### M0（已完成）

- 项目骨架、Fluxel 命名、模块边界与核心设计文档

### M1：CPU-only 通用内存与 Slot 核心（进行中）

- 已完成（2026-12-25）`memory` 模块：
  - `ByteSpan/TypedSpan<T>`、`as_typed<T>` 对齐/大小校验；
  - `BufferSpec`、`SlotLayout`（校验、偏移计算、视图）；
  - `MemoryPool`、`HostMemoryPool`（对齐分配、同形状块复用、统计）、`MemoryReservation`；
  - `SlotMemoryProvider`（绑定 pool + layout，检查 location）；
  - GoogleTest 用例 `tests/test_memory.cpp`（CTest），覆盖布局、对齐、RAII/移动、复用、provider、多线程竞争。
- 待实现 `runtime` 模块：`SlotId{index, generation}`、`SlotLease`、`SlotPool`（`try_acquire`/`try_acquire_for`）、`SlotPoolStats`。
- 后续测试：槽位耗尽/释放、RAII/移动语义、generation 防旧句柄、内存预留失败回滚、多线程竞争。
- 验收：CPU-only 构建与测试通过，无 CUDA 依赖。

### M2：运行时 Job / Queue / Lane 原语

- `BoundedJobQueue` + `DropPolicy`（`Block`/`DropNewest`/`DropOldest`）
- `Job`/`JobHandle`：key、SlotLease、状态、计时
- `Lane`/`CpuLane`：固定线程执行队列
- `Completion`/`ReleaseToken` 接口预留
- 测试：队列策略、同 Lane 串行、Completion 后才释放 Slot

### M3：Jetson WindowJob Phase 1

- Jetson 工程通过 `FLUXEL_ROOT` 或 git submodule 引入 Fluxel
- 新增 `native/app/include/app/window_job.hpp`、`native/app/src/window_job.cpp`
- `WindowJobPipeline` 使用 Fluxel SlotPool/MemoryPool/JobQueue/单推理 Lane
- 替换 `StreamSession` 的 `inference_pending_`/`deque<InferenceWindow>`
- 增加队列等待、丢弃窗口、Slot 使用率等指标
- 验收：结果与当前实现一致、无每窗口动态分配、停止/异常路径正常

### M4：设备与异步扩展

- MemoryPool 增加 Pinned/Device 后端
- Slot IQ 改为 mapped pinned memory，消除 Router 前 H2D
- 接入 CUDA event Completion，支持异步完成后再释放槽位
- 评估多 in-flight slot / Slot 工作区与 STFT 结果共享
