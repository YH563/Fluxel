# Fluxel

> 以调度器为核心、面向异构执行资源的数据流框架：单源 keyed DAG、类型化端口、固定容量槽位内存、显式 Job/Lane 执行。

[English](README.md) | 简体中文

当前阶段：**底层原语、数据 key/槽位内存、端口/节点模板、静态图与单线程调度器已完成** — `common`、`memory`、`buffer`、`execution`、`backend_cpu`、`graph`、`runtime` 均已实现并有测试覆盖；观测/性能分析钩子与多 Lane 前端是后续方向。

## 方向

Fluxel 聚焦实时/边缘数据流运行时中相互耦合的问题：

1. **单源静态 DAG**：一次 Invocation 执行一张单入口无环图；不做多源时间同步、图内环/反馈和运行时改图。
2. **端口边语义**：边连接输出端口到输入端口；每个输入端口恰好一条入边，输出端口可扇出；控制依赖用空布局端口表达。
3. **Keyed 同步**：每份数据版本携带 `DataKey` 并绑定在 `Slot` 上；多输入节点等同一 key 的必需输入齐备后执行。
4. **统一内存生命周期**：数据位于固定容量 `Slot` 中，由按 `Layout` 划分区域的 `SlotPool` 管理；只读扇出共享槽位，最后一个引用归还存储。
5. **异构执行**：CPU worker 与未来 GPU stream/NPU 队列通过统一 `Lane`/`Completion` 契约接入。
6. **静态容量规划**：槽位区域、缓冲深度、Job 槽位和内存池在初始化时确定；热路径不动态扩容。
7. **类型化节点**：开发者只写 `Inputs`/`Outputs` 端口列表与 `TaskResult run(const Inputs&, Outputs&)`；key、Job、队列由框架处理。

## 核心模型

- **Port 模板**：`Control`（空布局控制 Token）、`PortTraits<T>`、`In<T, QueueDepth = 1>`、`Out<T>`、`Inputs<In<...>...>`、`Outputs<Out<...>...>`；端口数量由模板参数个数确定，下标由声明顺序自动分配。
- **Node concept / 节点实例**：带 `Inputs`/`Outputs` 和 `run` 的普通 callable/结构体；`Graph::add_node<T>` 编译期检查并生成类型化 `TaskFn` 适配器。节点实例的配置/内部状态由开发者自己管理，框架只负责保活与调用。
- **Graph**：`source<T>()` 声明唯一 Source，`add_node<T>(...)` 加入节点，`connect(out_port, in_port)` 连接端口句柄，`build()` 校验并固化节点/端口/路由定长数组。没有单独的 Plan/编译产物类型。
- **DataKey / Slot**：公开的 `DataKey` 提供相等/哈希；源提交时调度器按单源单调序号生成 key，节点输出透传 key；调度器内部按 key 数值维护期望 key 并处理旧 key/跳 key；Job 不持有 key。
- **Memory / SlotPool**：`Layout { bytes, alignment, location }` 描述单个槽位数据；`SlotPool` 按 layout 预留共享槽位区域，支持 key 任意共存、引用计数、generation 与释放清 key。
- **Job / Completion / Lane**：
  - `Job` 是一次节点激活，绑定输入/输出 `Slot` 句柄与一次性 `Completion`，不存 key；
  - `CpuLane` 固定 worker 线程池执行同步 Job；`Lane` 是未来 CUDA/NPU 扩展点；当前调度器先绑定单个 `Lane`，多 Lane 路由前端待后续接入。
- **Scheduler / SchedulerInbox**：单线程调度器以输入端口号为下标持有边队列、输入槽位、节点期望 key 和路由表；节点空闲时才从队头取槽位，同 key 凑齐后申请输出 Slot、组装 Job 提交 Lane；完成事件经 `SchedulerInbox` 回到调度线程，输出按路由推入下游边队列，fanout 共享 Slot 句柄。

## 当前实现

| 模块 | 内容 | 状态 |
|---|---|---|
| `common` | `Error`、`DropPolicy`、`RingBuffer<T>`、`BoundedQueue<T>`、`DataKey`/`DataKeyHash` | 已实现 |
| `memory` | `ByteSpan`/`TypedSpan`、`Layout`/`layout_of<T>()`、`MemoryPool`/`HostMemoryPool`、`MemoryReservation` | 已实现 |
| `buffer` | `LayoutId`、`LayoutRegionSpec`、共享 `Slot`（key 元数据）、按 layout 区域的 `SlotPool` | 已实现 |
| `execution` | `JobId`、`TaskResult`、`TaskDescriptor`、`Completion`、`Job`、`JobPool`、`Lane` | 已实现 |
| `backend_cpu` | `CpuLane` 固定 worker 池 | 已实现 |
| `graph` | `port.hpp`、`node.hpp`、静态 `Graph`（Source/Node 连接、校验、路由、节点适配器） | 已实现 |
| `runtime` | 单线程 `Scheduler`、`SchedulerInbox`、边队列、输入槽位、key 对齐、源提交、fanout 路由、停止/失败清理 | 已实现（观测/性能钩子待接入） |

现有测试覆盖通用队列、内存池、Layout/SlotPool/Slot key 生命周期、Job/JobPool/Completion/CpuLane、端口模板、Node concept、静态图构建与节点执行适配，以及调度器端到端流转、fanout 共享、忙时槽位门控、资源重试、失败和停止清理。

## 构建与测试

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure
```

基准程序默认不构建，需显式开启：

```bash
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF -DFLUXEL_BUILD_BENCHMARKS=ON
cmake --build build-release -j
taskset -c 0-4 ./build-release/benchmarks/bench_scheduler            # 全部场景
taskset -c 0-4 ./build-release/benchmarks/bench_scheduler large      # 64KB 连续流 fanout/join
taskset -c 0-4 ./build-release/benchmarks/bench_scheduler complex    # 12 节点两级多路图
taskset -c 0-4 ./build-release/benchmarks/bench_scheduler copy       # 256KB 逐分支拷贝 vs 共享 Slot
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
├─ benchmarks/
└─ tests/
```

每个模块的接口位于 `api/<module>/<module>.hpp`，内部头在 `include/<module>/`，实现在 `src/`。内部执行原语不属于开发者公开 API。

## 路线

- **已完成**：基础原语、端口/节点模板、静态图、单线程调度器最小闭环与端到端测试。
- **控制与背压**：完整队列满/背压策略、Invocation 级取消、deadline/超时。
- **观测与性能分析**：Trace 事件环、错误记录、聚合统计、最新快照观测区/Tap；当前流转插入点已确定。
- **Lane 前端与执行优化**：多 Lane 按能力/模式路由、批量提交与完成通知、静态线性链融合。
- **动态化**：图定义编辑后重新构建新 Graph、多版本切换（在控制面完成）。
- **异构后端**：CUDA Lane（stream/event、pinned/device 内存、显式传输），后续 NPU 适配器。

## 文档

- [docs/DESIGN.md](docs/DESIGN.md) — 架构、图语义、端口/节点模型、内存/Slot、调度器职责与路线（英文）
- [docs/DESIGN.zh-CN.md](docs/DESIGN.zh-CN.md) — 对应中文版本

## 许可证

MIT 许可证，见 [LICENSE](LICENSE)。
