# Fluxel

> 以调度器为核心、面向异构执行资源的数据流任务框架：静态类型端口、keyed join、统一 span 内存、显式拷贝/同步与 Slot/Lane 调度。

当前阶段：**M1 已完成** — M0 骨架与设计文档、`memory` 模块与 `runtime` 的 Slot 层（`SlotClassId/SlotClassSpec/SlotId/Slot/SlotPool`）及 host 测试已落地，下一步进入 M2 的队列/Job/Lane 原语。

## 核心问题

Fluxel 聚焦数据流运行时中相互耦合的四个问题：

1. **类型化数据流**：任务支持多输入、多输出，端口有静态 `Schema`；不兼容必须在注册阶段暴露，不能靠运行期统一动态类型解释。
2. **多输入同一快照**：运行期数据与任务实例携带 `key`；一个任务的所有必需输入收到相同 `key` 才可启动，避免混帧。
3. **统一内存生命周期**：数据以 `BufferHandle`/`ByteSpan` 传递，任务边界使用 `TypedSpan<T>`；只读 fan-out 共享，最后一个消费者完成后才回收。
4. **显式并行与同步**：DAG 边给出偏序，Lane 容量决定实际并行/串行；拷贝、转换、跨 Lane 依赖都显式化、可统计、可优化。

## 核心设计

Fluxel 将“静态图”“内存/槽位”“运行时执行”分开：

- **数据流图（静态蓝图）**：
  - `TaskTemplate` 描述输入/输出端口、静态 `Schema`、Slot/workspace 需求和 Lane 约束；
  - 端口级数据流边连接 `src_node.output_port → dst_node.input_port`；
  - 图只描述结构和数据依赖，不包含运行时线程、流或内存分配。
- **统一内存与槽位**：
  - `SlotPool` 按 `SlotClass` 管理多种同形状槽位：每个 class 固定一份 `SlotLayout` 和 `capacity`，拥有独立 slab、空闲栈、generation 与等待队列；所有 class 共享同一个 `MemoryPool` 分配器（共享后端/缓存/统计，不要求物理上同一块连续内存）；
  - `SlotPool` 提供线程安全的 `try_acquire(class_id)`/`try_acquire_for`/`stats`，每个 class 有独立条件变量等待空位，**热路径不分配/释放内存**；
  - `Slot` 是共享引用句柄（`SlotId`/`SlotClassId`/layout/workspace）：拷贝共享同一槽位并增加引用计数，移动转移引用，只有最后一个引用析构或 `release()` 时才归还槽位；空布局 class 不申请 slab，但槽位仍可获取且 `data()==nullptr`；
  - `MemoryPool` 负责实际内存的分配、复用、对齐和位置（Host/Pinned/Device），`MemoryReservation` 是 move-only RAII 预留句柄，`HostMemoryPool` 默认只支持 Host；
  - `SlotLayout` 描述单个槽位所需的 workspace，公开 `buffers/required_bytes/max_alignment/index_of/offset_of/view`；
  - `SlotClass` 只表示槽位形状分配桶，不代表 Job/Task；`BufferVersion` 表示不可变数据版本，`BufferHandle`/`ByteSpan`/`TypedSpan<T>` 用于跨任务传递只读视图。
- **运行时执行**：
  - `Job` 代表某个 key 的一次执行实例，持有 `key`、输入/输出 `Slot` 共享引用、任务状态、计时与结果；
  - `JobQueue`/准入策略负责 `Block`、`DropNewest`、`DropOldest` 等策略，不放在 `SlotPool` 中；
  - `Lane` 是执行资源（CPU 线程/线程池、CUDA stream、推理 worker），拥有执行上下文但不拥有任务数据内存；
  - 调度器在输入同 key 就绪且目标 Lane 有空位时派发任务，完成后通过 `Completion` 通知并回收 `BufferVersion`/`Slot`。

核心不变量：

1. 多输入必须同 `key` 才启动。
2. Buffer 只在最后一个消费者完成后回收。
3. 同一时刻只有一个写者；多个读者只读共享。
4. 拷贝、转换和同步显式化，能统计、能优化。
5. `SlotPool` 统一管理槽位与 slab，`MemoryPool` 管底层内存，`Lane` 管执行；Slot 只有在所有 CPU/GPU 使用者真正完成后才能 release。
6. 丢新/丢旧等策略属于队列/准入层，不属于 `SlotPool` 核心。
7. 生命周期固定为 `MemoryPool > SlotPool > 全部 Slot`；`Slot` 共享引用句柄拷贝增加引用、移动使源句柄失效，`release()` 只释放当前引用且幂等，最后一个引用在 CPU/GPU 完成及 Completion 触发后归还槽位。

Slot 统计与生命周期摘要：
- `MemoryPoolStats`：未归还 reservation 数/字节数、历史峰值、累计预留次数、后端新分配次数与缓存复用次数；失败预留不污染统计。
- `SlotPoolStats`：`class_count`、总容量、当前占用、历史峰值、累计 acquire/release 次数与失败次数；`stats()` 返回锁内聚合快照。
- 每个非空 `SlotClass` 通过 `MemoryPool::reserve()` 持有独立 slab；`SlotPool` 析构时才把这些 slab 归还给 `MemoryPool`，销毁前必须确保所有 `Slot` 引用已析构或释放。
- `Slot` 的 payload 读写同步不由 `SlotPool` 的 mutex 保证；Job/Completion 负责写完成、发布与消费者引用，v1 禁止输入/输出共用同一槽位做 in-place 覆盖。

## 优势

- **减少拷贝**：队列只传句柄；只读 fan-out 共享；转换/迁移仅在必要时显式插入，并按需求去重。
- **减少同步**：同 Lane 顺序提交；跨 Lane 才建立依赖；只在消费方真正需要数据时等待。
- **多输入正确性**：keyed join 从语义上保证同一逻辑快照，不依赖队列碰巧对齐。
- **竞态可控**：不可变版本 + 消费者引用 + Slot/MemoryPool 分层生命周期，避免内存被提前覆盖或回收。
- **可观测**：拷贝字节数、同步等待、队列等待、Slot 使用率、并行度和延迟都作为显式指标。

## 非目标

- 不做通用图编译器或完整 DSP/流图生态。
- 不做编译器式图优化或自动算子生成。
- 不做抢占、动态改图、分布式、多 GPU。
- 首版不围绕具体设备算子调用设计。
- 首版禁 in-place，不做复杂内存规划和动态分支；WindowJob 先使用复合节点。

## 首个验证场景：Jetson WindowJob

Jetson RF 感知 Demo 的 WindowJob 是 Fluxel 的第一个外部使用场景，但窗口/模型业务逻辑留在应用层：

- 每个 `window_id` 对应一个 `Job`，持有 Fluxel `Slot`；
- `SlotLayout` 描述窗口 IQ、STFT 功率谱、ResNet 图像等工作区；
- 采集线程填槽位，`JobQueue` 管理 ready 窗口，推理 `Lane` 执行 Router + IQCNN/ResNet-STFT；
- 第一版以 `WindowInference` 复合节点 + Job 级 Slot 跑通；后续再拆 Router/Selector/专家节点。

```text
WindowJobPipeline（Jetson 应用层）
  ├─ SlotPool / MemoryPool    ← Fluxel memory/runtime
  ├─ BoundedJobQueue          ← Fluxel runtime
  ├─ InferenceWorkflow        ← Jetson 应用层
  └─ IQCNN / ResNet-STFT      ← Jetson 应用层
```

## 项目结构

```text
Fluxel/
├─ CMakeLists.txt
├─ README.md
├─ LICENSE
├─ docs/
│  └─ DESIGN.md
├─ modules/
│  ├─ common/
│  │  ├─ CMakeLists.txt
│  │  ├─ api/common/common.hpp     # 公开接口
│  │  ├─ include/common/           # 内部头文件（不对外）
│  │  └─ src/
│  ├─ graph/
│  │  ├─ CMakeLists.txt
│  │  ├─ api/graph/graph.hpp
│  │  ├─ include/graph/
│  │  └─ src/
│  ├─ memory/
│  │  ├─ CMakeLists.txt
│  │  ├─ api/memory/memory.hpp
│  │  ├─ include/memory/           # 内部工具头（如 detail/memory_math.hpp）
│  │  └─ src/
│  └─ runtime/
│     ├─ CMakeLists.txt
│     ├─ api/runtime/runtime.hpp
│     ├─ include/runtime/
│     └─ src/
└─ tests/
```

每个子项目：
- `api/<module>/<module>.hpp`：唯一公开接口头（如 `api/common/common.hpp`），只保留公开类型/类声明与接口声明；
- `include/<module>/`：内部头文件与 `detail/*State` 成员定义，只通过 PRIVATE include 路径供本模块 `src/` 使用；
- `src/`：函数实现（`as_typed<T>` 模板实现保留在公开头文件以便泛型实例化）。
- Slot 分层：`SlotLayout/MemoryPool/MemoryReservation` 在 `memory`；`SlotPool/Slot/SlotId/SlotClassId/SlotClassSpec` 在 `runtime`。

代码与注释风格统一遵循 `.clang-format` 与 `.clangd`，约定见 [docs/DESIGN.md §7.1](docs/DESIGN.md)。

## 文档

- [docs/DESIGN.md](docs/DESIGN.md) — 核心模型、内存/Slot/Lane 边界、图与运行时映射及实现路线

## 阶段规划

- **M0（已完成）**：项目结构、Fluxel 命名、模块边界与核心设计文档
- **M1（已完成）**：CPU-only 通用基础设施。
  - `memory` 模块：`ByteSpan/TypedSpan`、`BufferSpec/SlotLayout`、`MemoryPool/HostMemoryPool`、`MemoryReservation` 及 GoogleTest 用例 `tests/test_memory.cpp`；
  - `runtime` 模块：`SlotClassId/SlotClassSpec/SlotId/Slot/SlotPool/SlotPoolStats`（多 SlotClass 共享同一 MemoryPool 分配器、各 class 独立 slab/空闲栈/generation、共享引用 Slot 句柄与最后一个引用归还、等待获取）及 `tests/test_runtime.cpp`。
- **M2**：运行时执行原语：实现 `BoundedJobQueue`/`DropPolicy`、`Job`（输入/输出 Slot 共享引用、key/version/写发布语义）、`Lane`/`CpuLane`、`Completion` 预留接口与测试。
- **M3**：Jetson WindowJob Phase 1：使用 Fluxel 的 SlotPool/MemoryPool/JobQueue 替换当前推理窗口队列，单推理 Lane 同步执行，补充队列/丢弃/Slot 指标。
- **M4**：设备与异步扩展：为 MemoryPool 增加 Pinned/Device 后端，接入 mapped 输入、CUDA event Completion，评估 WindowJob Phase 2 异步槽位与 STFT 结果共享。

## 许可证

当前采用 **AGPL-3.0-only**（见 [LICENSE](LICENSE)），用于在项目公开早期防止未经授权的闭源/网络服务滥用。后续如切换为宽松协议，需要由版权持有人确认，并处理外部贡献者的许可授权。
