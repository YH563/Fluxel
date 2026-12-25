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
| Slot | 槽位使用权 + 固定 workspace 的运行时句柄 | 否，通过需求挂在 Node/Job 上 |
| Lane | 执行 Node 实例的线程/CUDA stream/资源队列 | 否 |

Slot 不提交任务；任务由 Job/Queue/Scheduler 提交给 Lane。

### 2.3 运行期实例与 key

静态模板运行期实例化为：

```text
JobInstance(key)
  ├─ NodeInstance(node_id, key)
  ├─ Slot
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

### 3.3 Slot、SlotClass、MemoryPool 与生命周期

Slot 是 Job 输入/输出数据与运行时资源的统一共享引用句柄；`SlotPool` 按同形状 `SlotClass` 分桶管理槽位准入，底层 slab 由 `MemoryPool` 提供。Slot 不持有 Job，方向保持 Job → Slot；key/version/写发布与完成门控由 Job/Completion 层在 Slot 之上管理。

```text
SlotPool
├─ 注册多个 SlotClassId / SlotClassSpec(layout, capacity)
├─ 所有 class 共享同一个 MemoryPool 分配器对象
├─ 每个 class 独立的 MemoryReservation slab（同一 MemoryPool 的多次 reserve）
├─ 每个 class 独立 SlotRecord[] / free_indices / generation / cv
└─ 聚合统计（class_count、capacity、in_use、peak、acquire/release/failure）

SlotClass（同形状分配桶）
├─ 一份固定 SlotLayout + capacity
├─ 独立 slab（空布局不申请内存）
├─ SlotRecord：class_id/id/ref_count/in_use/workspace/alignment
└─ 不属于 Job/Task，仅表示一类槽位形状

Slot（共享引用句柄，可拷贝）
├─ 非拥有 SlotPool* + SlotRecord*
├─ SlotId{index, generation} 与 SlotClassId
├─ SlotLayout / ByteSpan workspace 视图
└─ 拷贝增加 ref_count；最后一个引用析构/release() 才归还槽位

MemoryPool
├─ 分配/复用/对齐/回收实际内存块
├─ 管理 Host / Pinned / Device 位置
└─ 不感知任务、图、Lane 语义

Job
├─ key
├─ 输入/输出 Slot 共享引用
├─ BufferVersion / BufferHandle
└─ 状态、耗时、Completion
```

职责边界：

- `SlotClass` 是 `SlotPool` 内部的同形状分配桶：一份 `SlotLayout` + 固定 `capacity` + 独立 slab、空闲栈、记录、generation 和条件变量；同一 layout 在一个 `SlotPool` 内只注册一次；它只描述槽位形状，不代表 Job/Task 类型
- `SlotPool` 构造时接收非空 `SlotClassSpec` 列表，校验 `capacity > 0`、layout 不重复、所有 location 受支持以及容量/布局大小溢出；随后为每个非空 layout 的 class 独立向 `MemoryPool` 预留 `capacity * stride` slab（空布局不预留）；任一失败自动回滚，不留下部分 class/slab
- **共享一个 `MemoryPool`** 指共享同一个内存池分配器/后端实例（`reserve()` 入口、缓存和统计共享）；各 `SlotClass` 各自持有独立 `MemoryReservation`，不要求物理上位于同一块连续内存。真正单块连续 slab 属于后续 arena 策略
- 每个 class 的 workspace 按 `base + index * stride` 在构造期划分，地址与对齐在 `SlotPool` 生命周期内稳定；`try_acquire`/`try_acquire_for`/Slot 引用释放热路径只更新空闲栈、引用计数与状态，不分配或释放内存
- 各 class 容量独立，不能借用其他 class 的槽位；`Block`/`DropNewest`/`DropOldest` 等策略仍属于上层 `JobQueue`/准入策略
- `SlotId{index, generation}` 标识 class 内槽位身份；槽位归还时只接受 `class_id`、`index`、占用状态与 generation 都匹配的操作，成功后 generation 递增并跳过 0，防止重复归还或旧句柄误操作
- `Slot` 是 move/copy 共享引用句柄：拷贝增加同一槽位的引用计数，移动只转移引用且源句柄失效；析构或 `release()` 只释放当前句柄引用且幂等，只有最后一个引用释放后才归还槽位给 class，槽位在此之前不能被再次 acquire
- `Slot` 携带所属 `SlotClassId` 与 `layout()`；空布局槽位 `valid()==true`，但 `data()==nullptr`、`bytes()` 为空、`alignment()==0`；`SlotPool` 生命周期必须长于所有 `Slot`，`MemoryPool` 生命周期必须长于 `SlotPool`
- `Slot` 不持有 Job；Job 持有输入/输出 Slot 引用。`Slot` 的 payload 不提供自动数据锁，key/version/schema 处理、单写者写完成→发布、consumer 引用以及 CPU/GPU Completion 同步由 Job/完成事件层约束；v1 禁止输入输出共用同一 Slot 做 in-place 覆盖
- 生产/消费可共享同一 Slot 的只读引用；后续 Job 复用同一物理槽位前必须满足：所有 Slot 引用释放 + 所有消费者和 GPU 实际完成 + generation 递增，防止旧读者与下一个写者重叠
- 跨执行资源的“完成”必须是实际完成事件（`Completion`/event），而不是入队时间
- SlotPool 提供 `try_acquire(class_id)`/`try_acquire_for(class_id, timeout)`（失败返回无效 `Slot`）；归还只通过最后一个 `Slot` 引用释放触发

寿命流程：

```text
SlotPool 构造
  → 对每个非空 SlotClass 向共享 MemoryPool 独立 reserve 一块 slab
  → 每个 class 划分 capacity 个固定 workspace

try_acquire(class_id, timeout)
  → 从对应 class 空闲栈取槽位，ref_count=1，返回共享 Slot 句柄
  → Job 写入/处理数据（写完成与发布由 Job/Completion 约束）
  → fan-out 时拷贝 Slot 增加引用；输入输出以只读共享为主
  → 所有消费者与 GPU Completion 完成后，所有 Slot 引用释放
  → 最后一个 Slot 析构 / release() → 归还槽位给对应 class，generation++
  → 各 class slab 仅在 SlotPool 析构时归还 MemoryPool
```

当前 `memory` 模块的接口约定：

- `BufferSpec{name, bytes, alignment, location}`；`SlotLayout` 构造时校验名字非空/唯一、大小 >0、对齐为 2 的幂，并计算各 buffer 偏移与总对齐大小。
- `SlotLayout` 是值语义布局对象（公开头通过 PImpl 隐藏内部状态）；空布局 `required_bytes()==0`、`max_alignment()==1`；`view()` 先校验整块 storage 的大小与最大对齐，再按预计算偏移切片。
- `MemoryPool` 抽象提供 `reserve(bytes, alignment)`、`supports(location)` 与统计；`reserve` 只在成功获得内存后更新统计，`bytes==0`、非法对齐或底层失败均抛出 `common::Error`。
- `MemoryPoolStats` 记录 `active_reservations/active_bytes/peak_active_bytes/total_reservations/backend_allocations/reused_blocks`；读取由锁保护并返回快照。
- `MemoryReservation` 是 move-only RAII 预留句柄，析构/`reset()` 归还内存；空句柄 `valid()==false`、`data()==nullptr`、`size()/alignment()==0`；`MemoryPool` 生命周期必须长于其所有 reservation。
- `HostMemoryPool` 默认只支持 `MemoryLocation::Host`，使用对齐 `operator new/delete` 并按 `(bytes, alignment)` 缓存复用已归还块；Pinned/Device 留给 M4 后端扩展。
- `SlotPool` 注册 `SlotClass` 时通过 `MemoryPool` 检查各 buffer 的 `location` 支持情况，空布局 class 不分配内存。

当前 `runtime` 的 Slot 接口约定（M1）：

- `SlotPool(memory::MemoryPool&, std::vector<SlotClassSpec>)` 要求 class 列表非空、每个 `capacity > 0`、layout 不重复；每个非空 class 独立向同一个 `MemoryPool` 分配器 `reserve(stride * capacity, max_alignment)`，但 slab 之间不要求连续
- `SlotClassId` 标识池内 class，`SlotClassSpec{layout, capacity}` 用于注册；`class_count()`、`find_class(layout)`、`layout(class_id)`、`capacity(class_id)` 提供 class 查询；class 构造后不再变化
- `SlotId{index, generation}` 标识 class 内槽位；`Slot` 携带 `class_id` 与 `layout()`，空布局槽位 `valid()==true`，但 `data()==nullptr`、`bytes()` 为空、`alignment()==0`；无效句柄的 `id()` 为 `{0,0}`、`class_id()` 为无效 `SlotClassId`
- `Slot` 是共享引用句柄，公开 `valid/id/class_id/layout/data/bytes/size/alignment/release`；拷贝增加 `SlotRecord::ref_count`，移动使源为空，`release()` 只释放当前引用且幂等；最后一个引用释放时才触发 class 归还并推进 generation
- `try_acquire(class_id)` 非阻塞，名额耗尽立即返回空句柄；`try_acquire_for(class_id, timeout)` 在对应 class 的条件变量上等待归还唤醒，超时或失败同样返回空句柄；两类失败都累计 `acquire_failures`；无效 `class_id` 抛出 `common::Error`
- `SlotPoolStats` 记录 `class_count/capacity/in_use/peak_in_use/total_acquires/total_releases/acquire_failures`（所有 class 聚合）；`stats()` 在锁内复制快照，`class_count/layout/capacity/pool` 构造后只读
- 生命周期固定为 `MemoryPool > SlotPool > Slot`：销毁 `SlotPool` 前必须先销毁或释放所有 `Slot`；`SlotPool` 析构才把所有 class slab 归还给 `MemoryPool`；`SlotPool` 的 mutex 只保护槽位状态/引用切换/统计，不保护 payload 数据
- 生产/消费共享同一物理槽位时，必须由 Job/Completion 保证写完成→发布→只读消费的 happens-before；最后一个 Slot 引用释放且实际执行完成后才能复用，v1 禁止 in-place 覆盖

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
- Slot 与 Lane 分离：Slot 是共享引用数据/内存资源，Lane 是执行资源；一个 Job 的节点可以跨 Lane 执行，Slot 引用可随 Job 贯穿多个 Lane，多个消费者通过拷贝共享只读数据，直到所有完成事件结束；异步路径须由 Completion 触发最后一个 `Slot` 引用释放，不能按入队时间归还

### 4.2 Job 与队列

- `Job` 绑定 `key + 输入/输出 Slot 共享引用 + NodeInstance 状态`；任务提交由 `Job`/`JobQueue`/调度器完成，不由 Slot 完成
- Job 的输入输出槽位使用 `Slot` 共享引用句柄：输出 Slot 写完成后发布给下游；fan-out 输入通过拷贝 `Slot` 共享只读数据；所有消费者完成且最后一个引用释放后槽位才能归还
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
5. SlotPool 按 SlotClass 管理同形状槽位并共享 MemoryPool 分配器，MemoryPool 提供底层内存，Lane 管理执行；Slot 不直接分配底层内存、不提交任务
6. Slot 是共享引用句柄；只有等所有 CPU/GPU 使用者实际完成后，最后一个引用才能归还槽位
7. 丢新/丢旧/阻塞等策略位于队列/准入层，不进入 SlotPool 核心

## 6. v1 边界

包含：

- 静态 DAG 模板与端口/边注册校验
- Job/Task 实例与 keyed join
- 不可变 BufferHandle/ByteSpan/TypedSpan、消费者引用计数
- 通用内存基础设施：`BufferSpec`、`SlotLayout`、`MemoryPool`、`MemoryReservation`
- 通用槽位基础设施：`SlotId`、`SlotClassId`、`SlotClassSpec`、`Slot`、`SlotPool`、`SlotPoolStats`
- `BoundedJobQueue`/`DropPolicy`、`Job`、CPU Lane（线程池/固定容量）
- 基础指标（队列等待、拷贝/转换计数、同步等待、Slot 使用率、端到端延迟）
- 确定性测试：缺输入不启动、key 不混用、fan-in/fan-out、生命周期、Lane 串行/并行、Slot 耗尽、多 class 共享分配器、共享引用计数、构造失败清理与等待唤醒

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
| `memory` | ByteSpan/TypedSpan、BufferSpec/SlotLayout、MemoryPool、MemoryReservation | 任务状态、Lane、图 |
| `graph` | Node/TaskTemplate、端口/边、Schema、静态校验与规划 | 线程/流/内存分配 |
| `runtime` | SlotPool/SlotClass/Slot、JobQueue/DropPolicy、Job、Lane/CpuLane、Completion、Scheduler | 图拓扑定义、具体设备算子 |

- 每个模块只有 `api/<module>/<module>.hpp` 一个公开接口头（如 `api/common/common.hpp`），只保留公开类型/类声明与接口声明；模板 `as_typed<T>` 因泛型实例化保留实现
- `include/<module>/` 存放内部头文件与 `detail/*State` 成员定义（如 `include/memory/detail/memory_state.hpp`），只通过模块的 PRIVATE include 路径供本模块 `src/` 使用，不对下游暴露
- `src/` 下的函数实现与内部头不跨模块暴露
- 依赖方向固定为 `common → graph/memory → runtime`，不允许反向依赖
- Slot 相关类型按职责拆分：`SlotLayout`、`MemoryPool`、`MemoryReservation` 在 `memory`；`SlotPool/SlotClass/Slot/SlotId` 在 `runtime`
- `SlotPool` 为每个 `SlotClass` 通过 `MemoryPool::reserve()` 获取独立 slab，不反向侵入 MemoryPool 内部；`Slot` 只通过共享引用计数和 `SlotPool` 归还槽位使用权

### 7.1 代码与注释风格约定

所有 `api/`、`include/`、`src/`、`tests/` 下的 C++ 代码统一遵循：

- **格式**：以 `.clang-format` 为准（LLVM 基底、4 空格缩进、100 列、命名空间缩进、指针左对齐；类型/函数 Allman 大括号，控制语句 K&R）。提交前用 `clang-format --style=file --dry-run --Werror` 校验，全部源码须零违规。
- **公开接口注释**：`api/<module>/<module>.hpp` 用 Doxygen 风格——类型/类与方法用 `/** @brief ... */` 多行或单行块，参数与异常用 `@param` / `@throws`（如 `@throws common::Error ...`），结构体/类成员行尾说明用 `///<`。
- **内部头注释**：`include/<module>/detail/*` 首行注明「Fluxel <module> 模块内部...；不通过 api/ 暴露，不属于公开接口。」；命名空间闭合处写 `} // namespace fluxel::<module>::detail`。
- **实现注释**：`src/` 与 `tests/` 中的行内说明使用 `//` 中文短句，解释意图或约束（如异常安全、锁序、生成代际），不重复代码本身。
- **include 纪律**：遵循 `.clangd` 的 `UnusedIncludes: Strict`——只直接包含本文件用到的头，公开头不引入多余模块头；`compile_commands.json` 由 CMake 导出供 clangd 使用。
- **风格检查记录**：2026-12-25 对 M1 全部源码执行 `clang-format` 全量校验；Slot 重构后已重新格式化并构建测试通过，注释风格与既有 `memory` 模块对齐。

## 8. WindowJob 映射示例

Jetson WindowJob 是 Fluxel 的第一批外部使用场景，窗口/模型逻辑留在应用层：

### 8.1 v1：复合节点 + Job 级 Slot

```text
[WindowSource] --IQWindow--> [WindowInference] --Classification--> [ResultSink]
```

- `WindowInference` 是复合 Node，内部执行 Router → IQCNN/ResNet-STFT
- 节点声明 `SlotLayout`（IQ 输入、STFT 功率谱、ResNet 输入图像等）
- 每个 `window_id` 创建一个 Job + 输入/输出 Slot 共享引用
- 推理 Lane 执行 Job；结果拷贝到 host 后，确认 GPU/消费者完成且所有 Slot 引用释放后再归还槽位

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
  ├─ Fluxel::runtime::SlotPool / Slot / JobQueue / Lane / Completion
  ├─ InferenceWorkflow（Router / IQCNN / ResNet-STFT）
  └─ CudaStftExecutor / TensorRT adapters
```

Fluxel 不包含 `InferenceWindowResult`、ResNet/IQCNN、TensorRT 或具体窗口长度；Jetson 不重新实现 SlotPool/MemoryPool/队列丢弃策略。

## 9. 实现路线

### M0（已完成）

- 项目骨架、Fluxel 命名、模块边界与核心设计文档

### M1：CPU-only 通用内存与 Slot 核心（已完成，2026-12-25）

- `memory` 模块：
  - `ByteSpan/TypedSpan<T>`、`as_typed<T>` 对齐/大小校验；
  - `BufferSpec`、`SlotLayout`（校验、偏移计算、视图）；
  - `MemoryPool`、`HostMemoryPool`（对齐分配、同形状块复用、统计）、`MemoryReservation`；
  - GoogleTest 用例 `tests/test_memory.cpp`（CTest），覆盖布局、对齐、RAII/移动、复用、多线程竞争。
- `runtime` 模块 Slot 层：
  - `SlotId{index, generation}`、`SlotClassId`、`SlotClassSpec`、`Slot`（共享引用句柄，绑定 `SlotPool*`/`SlotRecord*`、class/layout 与固定 workspace；拷贝增加引用，最后一个引用析构/`release()` 才归还槽位）、`SlotPool`（多 `SlotClass` 分桶、各 class 独立向共享 `MemoryPool` 预留 slab、`try_acquire(class_id)`/`try_acquire_for`、generation 校验与按 class 等待唤醒）、`SlotPoolStats`；
  - `Slot` 显式标注完成门控与共享语义：M1 同步路径最后一个引用析构即归还槽位使用权，M2/M4 异步路径须由 Completion/完成事件触发最后一个引用释放；各 class slab 仅在 `SlotPool` 析构时归还 `MemoryPool`；
  - GoogleTest 用例 `tests/test_runtime.cpp`，覆盖多 class 共享 MemoryPool 分配器、按 class 独立耗尽/释放、共享引用计数/拷贝赋值/移动、固定 workspace 复用与 generation 递增、空布局 class、构造失败清理、按 class 等待超时与唤醒、多线程竞争。
- 验收：CPU-only 构建与测试通过，无 CUDA 依赖。

### M2：运行时 Job / Queue / Lane 原语

- `BoundedJobQueue` + `DropPolicy`（`Block`/`DropNewest`/`DropOldest`）
- `Job`/`JobHandle`：key、输入/输出 Slot 共享引用、key/version 写发布状态与 Completion 门控、状态、计时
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
