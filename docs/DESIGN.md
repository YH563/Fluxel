# YHFlow 设计草案

- 状态：Draft
- 日期：2026-12-24
- 范围：M0 / 首版 CPU-only 核心的概念与边界

## 1. 定位

YHFlow 是一个面向有界数据流任务的轻量 DAG 规划与运行时，关注：

- 静态类型化的端口与数据流边
- 多输入/多输出的 keyed join
- 统一字节/span 内存管理与 Buffer 生命周期
- Slot/Lane 调度以及显式拷贝、转换和同步

它不尝试成为通用流图框架或编译器；目标是让数据流任务的类型、生命周期、并行和拷贝代价清晰可见，并能在 CPU-first 的核心上逐步扩展设备执行。

## 2. 逻辑数据流模型

### 2.1 任务、端口和边

```text
TaskTemplate
├─ id / name
├─ inputs:  [{port, schema, required}]
├─ outputs: [{port, schema}]
└─ resource requirement (lane / capability)

Edge
├─ src_task, src_output_port
├─ dst_task, dst_input_port
└─ schema (由两端端口约束)
```

- 边表示**数据流向**，连接输出端口到输入端口
- 任务依赖由数据流边推导，不单独维护任务级依赖边
- 一个任务可有多个输入端口、多个输出端口
- 同一输出端口可以 fan-out 到多个下游（只读共享同一次数据版本）
- 多个输入构成 fan-in；任务必须等所有必需输入就绪
- 图必须无环；注册/构建阶段校验
- 每个输出端口/数据版本只能有一个生产者

### 2.2 运行期实例与 key

静态模板运行期实例化为：

```text
JobInstance(key)
  └─ TaskInstance(node_id, key)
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

### 2.3 逻辑图与物理计划分离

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
- v1 使用手写 `SchemaOf<T>` traits；后续可替换为 C++26 静态反射生成
- 反射/自动生成只负责描述，不能替代显式转换规则

### 3.2 BufferVersion 与共享

- 每个任务输出新的不可变 `BufferVersion`
- 单写者、多只读读者；v1 禁止 in-place 写
- 相同 schema + 只读访问：多个消费者直接共享
- 兼容 view：零拷贝视图
- 不兼容 schema：显式转换任务
- 位置不匹配（后续设备模型）：显式迁移任务

多消费者按需求 `(location, layout, access)` 分组：同组只物化一次，组内共享。

### 3.3 Slot 与生命周期

```text
Slot
├─ job/task 状态
├─ job 内存 arena / buffer 引用
└─ 释放单位
```

- Slot 同时是调度准入单位和 Job 内存生命周期单位
- 每个 BufferVersion 有消费者引用计数
- 写完成前不能读；最后一个消费者完成后才能回收/复用
- 跨 stream 消费者的“完成”必须是实际完成事件，而不是入队时间
- Slot 满时执行有界准入/丢弃策略（具体策略后续确定）

## 4. 执行与调度模型

### 4.1 Lane

```text
Lane {
  id,
  concurrency,   // CPU 池 > 1；CUDA stream = 1
  submit(task),
  completion
}
```

- 任务只声明所需 Lane/资源，不直接操作线程或 stream
- 同 Lane 容量满时，其他就绪任务等待
- 同一 CUDA stream / 独占引擎容量为 1，天然串行
- 不同 Lane 且资源允许时才可能真正并行

### 4.2 并行与串行

- DAG 中有向路径相连 → 强制串行
- DAG 中不可比 → 潜在并行
- Lane 容量、独占资源、内存上限不足 → 仍可能被调度为串行
- 静态分析可给出拓扑层级、关键路径、潜在并行集合
- 运行期按“输入同 key 就绪 + 目标 Lane 有空位”派发

### 4.3 同步与竞态规则

- 逻辑数据竞态：通过不可变版本、单写者/多只读读者、完成后的消费者计数消除
- 调度状态竞态：Slot/Job/Join 表由单所有者（单调度线程或 per-key shard）管理
- 跨 Lane 依赖：使用事件/完成 token，不依赖时间假设
- Host 只在真正需要数据时等待；不使用全局 device 同步
- 未来 CUDA 后端继续遵守“完成事件之后才释放/复用”的约束

## 5. 核心不变量

1. 多输入必须同 key 才启动
2. Buffer 只在最后一个消费者完成后回收
3. 同一时刻只有一个写者，读者只读共享
4. 拷贝、转换和同步显式化，可统计、可优化

## 6. v1 边界

包含：

- 静态 DAG 模板与端口/边注册校验
- Job/Task 实例与 keyed join
- 不可变 BufferHandle/ByteSpan/TypedSpan、消费者引用计数
- CPU Lane（线程池/固定容量）与基础调度器
- 基础指标（队列等待、拷贝/转换计数、同步等待、端到端延迟）
- 确定性测试：缺输入不启动、key 不混用、fan-in/fan-out、生命周期、Lane 串行/并行

暂不包含：

- CUDA/TensorRT 具体实现、设备位置迁移、事件级异步
- in-place、liveness 复用、复杂内存规划
- 动态分支/DAG 修改、抢占、优先级调度
- 分布式、多 GPU、跨进程

## 7. 与 GNU Radio 的关系

GR 提供成熟的连续流 block、环形边缓冲和 SDR 生态；YHFlow 不重复实现 DSP block 框架，而是关注：

- 静态类型契约与显式转换任务
- 有限 Job 的 keyed 多输入快照
- 统一的 buffer 生命周期与 Slot 管理
- 可度量、可减少的拷贝与线程同步
- 未来 CPU/GPU 异构 Lane 的调度边界
