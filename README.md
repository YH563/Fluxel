# YHFlow

> 面向有界数据流任务的轻量 DAG 规划与运行时：静态类型端口、keyed join、统一 span 内存、显式拷贝/同步与 Slot/Lane 调度。

当前阶段：**M0 — 项目骨架与设计文档**。先固定模块边界、核心模型和 v1 范围，业务实现从 M1 开始。

## 核心问题

YHFlow 聚焦数据流运行时中相互耦合的四个问题：

1. **类型化数据流**：任务支持多输入、多输出，端口有静态 `Schema`；不兼容必须在注册阶段暴露，不能靠运行期统一动态类型解释。
2. **多输入同一快照**：运行期数据与任务实例携带 `key`；一个任务的所有必需输入收到相同 `key` 才可启动，避免混帧。
3. **统一内存生命周期**：数据以 `BufferHandle`/`ByteSpan` 传递，任务边界使用 `TypedSpan<T>`；只读 fan-out 共享，最后一个消费者完成后才回收。
4. **显式并行与同步**：DAG 边给出偏序，Lane 容量决定实际并行/串行；拷贝、转换、跨 Lane 依赖都显式化、可统计、可优化。

## 核心设计

首版只有三个一等对象：

- **数据流图**：`TaskTemplate`（多输入/多输出端口）+ 端口级数据流边 + `(node, key)` 任务实例；边传递 `(key, BufferHandle)`。
- **统一内存**：静态 `Schema` + 不可变 `BufferVersion` + `BufferHandle`/`ByteSpan`/`TypedSpan<T>` + `Slot` 生命周期与消费者引用计数。
- **执行资源**：`Lane`（带容量的执行单元）+ `Scheduler`（依赖就绪、同 key join、Lane 派发、完成回收）。

四条核心不变量：

1. 多输入必须同 `key` 才启动。
2. Buffer 只在最后一个消费者完成后回收。
3. 同一时刻只有一个写者；多个读者只读共享。
4. 拷贝、转换和同步显式化，能统计、能优化。

## 优势

- **减少拷贝**：队列只传句柄；只读 fan-out 共享；转换/迁移仅在必要时显式插入，并按需求去重。
- **减少同步**：同 Lane 顺序提交；跨 Lane 才建立依赖；只在消费方真正需要数据时等待。
- **多输入正确性**：keyed join 从语义上保证同一逻辑快照，不依赖队列碰巧对齐。
- **竞态可控**：不可变版本 + 消费者引用 + Slot 生命周期，避免数据被提前覆盖或回收。
- **可观测**：拷贝字节数、同步等待、队列等待、并行度和延迟都作为显式指标。

## 非目标

- 不做通用图编译器或完整 DSP/流图生态。
- 不做编译器式图优化或自动算子生成。
- 不做抢占、动态改图、分布式、多 GPU。
- 首版不围绕具体设备算子调用设计。
- 首版禁 in-place，不做复杂内存规划和动态分支。

## 项目结构

```text
YHFlow/
├─ CMakeLists.txt
├─ README.md
├─ LICENSE
├─ docs/
│  └─ DESIGN.md
├─ modules/
│  ├─ common/
│  │  ├─ CMakeLists.txt
│  │  ├─ api/yhflow/common.hpp
│  │  └─ src/
│  ├─ graph/
│  │  ├─ CMakeLists.txt
│  │  ├─ api/yhflow/graph.hpp
│  │  └─ src/
│  ├─ memory/
│  │  ├─ CMakeLists.txt
│  │  ├─ api/yhflow/memory.hpp
│  │  └─ src/
│  └─ runtime/
│     ├─ CMakeLists.txt
│     ├─ api/yhflow/runtime.hpp
│     └─ src/
└─ tests/
```

每个子项目只通过 `api/yhflow/<module>.hpp` 导出接口，`src/` 为私有实现。

## 文档

- [docs/DESIGN.md](docs/DESIGN.md) — 核心模型、内存模型、调度与同步设计

## 阶段规划

- **M0**：项目结构、模块边界与核心设计文档
- **M1**：CPU-only 最小核心（静态 DAG、keyed join、BufferHandle/refcount、CPU Lane、测试）
- **M2**：显式转换/拷贝规划与内存池扩展
- **M3**：设备位置与异步执行后端适配

## 许可证

当前采用 **AGPL-3.0-only**（见 [LICENSE](LICENSE)），用于在项目公开早期防止未经授权的闭源/网络服务滥用。后续如切换为宽松协议，需要由版权持有人确认，并处理外部贡献者的许可授权。
