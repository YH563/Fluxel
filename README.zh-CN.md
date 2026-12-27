# Fluxel

> 以调度器为核心、面向异构执行资源的数据流框架：静态类型端口、keyed 同步、固定容量内存、显式传输与统一的 Job/Lane 执行模型。

[English](README.md) | 简体中文

当前阶段：**早期执行原语已完成** — `common`、`memory`、`buffer`、`execution`、`backend_cpu` 已落地并有测试覆盖；`graph` 与 `runtime` 目前是壳，下一步接入图/计划和调度器。

## 方向

Fluxel 聚焦流式数据流运行时中相互耦合的问题：

1. **图优先定义**：开发者声明处理节点、类型化输入/输出端口、节点内部状态以及端口间的边。
2. **Keyed 同步**：每份数据版本携带框架管理的 key，多输入节点只有在同一 key 的必需输入都到齐后才执行。
3. **统一内存生命周期**：数据位于固定容量槽位中，由 `SlotPool`/`MemoryPool` 管理；只读扇出共享槽位，最后一个引用归还存储。
4. **异构执行**：CPU worker 与 GPU stream/NPU 队列通过统一的 `Lane` 和 `Completion` 契约接入。
5. **静态规划**：端口布局、缓冲容量、Job 槽位和内存池在初始化时确定；热路径不会动态增长内存。
6. **流式缓冲（规划中）**：模块面对类型化读/写端口接口，环形缓冲内部结构、key 元数据和游标由框架隐藏。

## 核心模型

- **Node / TaskTemplate（规划中的图层）**：静态处理定义，包含固定输入/输出端口布局、持久 callable/状态、并发策略和 Lane 能力要求。
- **Job**：某个节点在某个 key 上的一次执行激活，同时也是交给 Lane 的执行单元：
  - 持有输入/输出 `Slot` 句柄和一次性 `Completion`；
  - 记录 `JobId`、`JobKey`、节点/任务引用、输入/输出 key，以及最小生命周期与计时信息；
  - 不持有 Workspace、原始视图、callable 状态、后端执行上下文，也不再有独立 `WorkItem` 包装。
- **Completion**：内嵌在 Job 中的一次性结果信封；Lane/worker 触发后通过 `CompletionSink::notify(Job*)` 通知调度器。
- **Lane / CpuLane**：执行后端抽象。`CpuLane` 用固定 worker 线程池执行同步 Job；`Lane` 是后续 CUDA 与 NPU 后端的扩展点。
- **Memory / Slot**：
  - `MemoryPool` 通过 move-only RAII 句柄 `MemoryReservation` 预留对齐内存块；
  - `SlotLayout` 描述单个槽位内固定的命名 buffer；
  - `SlotPool` 把同形状槽位分成 `SlotClass` 桶，每个 class 有独立 slab、空闲栈和 generation；
  - `Slot` 是共享引用计数句柄，最后一次释放将槽位归还所属 class。
- **任务接口**：
  - 开发者侧只有类型化输入/输出：`TaskResult run(const Inputs&, Outputs&)`；
  - 任务契约中不出现 Workspace、key、`ByteSpan` 或上下文参数；
  - 模块配置与持久状态保存在节点的 callable/functor/lambda 中，局部临时状态由模块自己管理。
- **Key 语义（目标设计）**：
  - 外部调用方提供初始 key，所有源从同一个 key 开始；
  - 框架用确定性 `KeyPolicy` 负责 key 推进；
  - `NodePlan` 声明每个节点的 key 转移规则，使调度器在完成前就能知道当前 Job 的 key 及其输出 key；
  - 允许多个 key 同时在飞；未来流式缓冲中的记录携带 key 元数据；
  - 汇合到同一节点的分支必须产生相同的 key —— 普通节点默认透传，显式 key 推进由计划校验。

## 当前实现

| 模块 | 内容 | 状态 |
|---|---|---|
| `common` | `Error`、`DropPolicy`、固定容量 `RingBuffer<T>`、线程安全 `BoundedQueue<T>` | 已实现 |
| `memory` | `ByteSpan`/`TypedSpan`、`BufferSpec`/`SlotLayout`、`MemoryPool`/`HostMemoryPool`、`MemoryReservation` | 已实现 |
| `buffer` | `SlotId`、`SlotClassId`、`SlotClassSpec`、共享 `Slot`、多 class `SlotPool` | 已实现 |
| `execution` | `JobKey`、`JobId`、`TaskResult`、`TaskDescriptor`、`Completion`、`Job`、`JobPool`、`Lane` | 已实现 |
| `backend_cpu` | `CpuLane` 固定 worker 线程池 | 已实现 |
| `graph` | 未来 `TaskTemplate`/图/计划层 | 壳 |
| `runtime` | 未来调度器/运行时门面 | 壳 |

现有测试覆盖通用队列、内存/Slot 生命周期、Job 校验与状态迁移、JobPool 复用、Completion 一次性语义，以及 CpuLane 并发与关闭行为。

## 构建与测试

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure
```

## 项目结构

```text
Fluxel/
├─ CMakeLists.txt
├─ README.md / README.zh-CN.md
├─ LICENSE
├─ docs/
│  ├─ DESIGN.md
│  └─ DESIGN.zh-CN.md
├─ modules/
│  ├─ common/
│  ├─ memory/
│  ├─ buffer/
│  ├─ execution/
│  ├─ backend_cpu/
│  ├─ graph/
│  └─ runtime/
└─ tests/
```

每个模块的接口位于 `api/<module>/<module>.hpp`，内部头在 `include/<module>/`，实现在 `src/`。内部执行原语不属于开发者公开 API。

## 路线

- **下一步**：实现 `TaskTemplate`/`NodePlan`/`Graph` 编译与单线程 `Scheduler`（JoinTable、JobPool、SlotPool、Completion inbox），随后打通 CpuLane 端到端流水线。
- **流式缓冲层**：固定容量环形缓冲 + GR 风格类型化读写接口、记录 key 元数据、消费者游标和显式反压策略。
- **异构后端**：CUDA Lane（stream/event、显式 pinned/device 传输），后续 NPU 适配器。
- **可观测与代码生成**：trace/metrics 模块以及可选 C++ 图导出。

## 文档

- [docs/DESIGN.md](docs/DESIGN.md) — 架构、执行模型、key 语义、内存约束与路线（英文）
- [docs/DESIGN.zh-CN.md](docs/DESIGN.zh-CN.md) — 对应中文版本

## 许可证

MIT 许可证，见 [LICENSE](LICENSE)。
