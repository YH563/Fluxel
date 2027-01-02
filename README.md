# Fluxel

> A scheduler-centric dataflow framework for heterogeneous execution resources: single-source keyed DAGs, typed ports, fixed-capacity slot memory, and explicit Job/Lane execution.

English | [简体中文](README.zh-CN.md)

Current stage: **core primitives, data-key/slot memory, port/node templates, static graphs, and the single-threaded scheduler are complete** — `common`, `memory`, `buffer`, `execution`, `backend_cpu`, `graph`, and `runtime` are implemented and tested; observation/profiling hooks and a multi-lane frontend are next.

## Direction

Fluxel focuses on the coupled problems of real-time/edge dataflow runtimes:

1. **Single-source static DAG**: one invocation executes a single-entry acyclic graph; no multi-source time synchronization, in-graph cycles/feedback, or runtime graph rewiring.
2. **Port-edge semantics**: edges connect output ports to input ports; every input port has exactly one incoming edge, outputs may fan out; control dependencies use empty-layout ports.
3. **Keyed synchronization**: every data version carries a `DataKey` bound to its `Slot`; a multi-input node runs only when all required inputs for the same key are ready.
4. **Unified memory lifetime**: data lives in fixed-capacity `Slot`s managed by `SlotPool` regions partitioned by `Layout`; read-only fan-out shares slots and the last reference returns storage.
5. **Heterogeneous execution**: CPU workers and future GPU streams/NPU queues share the `Lane`/`Completion` contracts.
6. **Static capacity planning**: slot regions, queue depths, Job slots, and memory pools are fixed at initialization; no hot-path growth.
7. **Typed nodes**: developers only provide `Inputs`/`Outputs` port lists and `TaskResult run(const Inputs&, Outputs&)`; keys, Jobs, and queues are framework-managed.

## Core model

- **Port templates**: `Control` (empty-layout token), `PortTraits<T>`, `In<T, QueueDepth = 1>`, `Out<T>`, `Inputs<In<...>...>`, `Outputs<Out<...>...>`; port count is template arity and indices follow declaration order.
- **Node concept / node instances**: ordinary callables/structs with `Inputs`/`Outputs` and `run`; `Graph::add_node<T>` validates at compile time and generates a typed `TaskFn` adapter. Node instance configuration/state is developer-owned; the framework only keeps it alive and invokes it.
- **Graph**: `source<T>()` declares the unique source, `add_node<T>(...)` adds nodes, `connect(out_port, in_port)` connects port handles, and `build()` validates and freezes node/port/route fixed arrays. There is no separate Plan/compiler artifact type.
- **DataKey / Slot**: public `DataKey` provides equality/hash; the scheduler generates keys from the single-source monotonic sequence on commit and nodes pass them through; internally the scheduler tracks expected keys by value for stale/gapped key handling; a Job does not store a key.
- **Memory / SlotPool**: `Layout { bytes, alignment, location }` describes one contiguous slot unit; `SlotPool` reserves shared slot regions per layout with arbitrary key coexistence, ref-counting, generation, and key clearing on release.
- **Job / Completion / Lane**:
  - a `Job` is one node activation binding input/output `Slot` handles and a one-shot `Completion`, with no key field;
  - `CpuLane` runs synchronous Jobs on a fixed worker pool; `Lane` is the extension point for future CUDA/NPU backends; the scheduler currently binds one `Lane`, with a multi-lane frontend planned.
- **Scheduler / SchedulerInbox**: the single-threaded scheduler owns per-input-port edge queues, input slots, expected-key table, and route tables; queue heads enter slots only when the node is idle, and same-key inputs trigger output Slot acquisition, Job assembly, and Lane submission. Completions return through `SchedulerInbox`; outputs are pushed along routes and fan-out shares Slot handles.

## Current implementation

| Module | Contents | Status |
|---|---|---|
| `common` | `Error`, `DropPolicy`, `RingBuffer<T>`, `BoundedQueue<T>`, `DataKey`/`DataKeyHash` | Implemented |
| `memory` | `ByteSpan`/`TypedSpan`, `Layout`/`layout_of<T>()`, `MemoryPool`/`HostMemoryPool`, `MemoryReservation` | Implemented |
| `buffer` | `LayoutId`, `LayoutRegionSpec`, shared `Slot` (key metadata), layout-region `SlotPool` | Implemented |
| `execution` | `JobId`, `TaskResult`, `TaskDescriptor`, `Completion`, `Job`, `JobPool`, `Lane` | Implemented |
| `backend_cpu` | `CpuLane` fixed worker pool | Implemented |
| `graph` | `port.hpp`, `node.hpp`, static `Graph` (source/node connections, validation, routes, node adapter) | Implemented |
| `runtime` | single-threaded `Scheduler`, `SchedulerInbox`, edge queues, input slots, key alignment, source commit, fan-out routing, failure/stop cleanup | Implemented (observation/profiling hooks pending) |

Tests cover common queues, memory pools, Layout/SlotPool/Slot key lifecycle, Job/JobPool/Completion/CpuLane, port templates, Node concept, static graph construction, node execution adaptation, and scheduler end-to-end flow, shared fan-out, busy staging gate, resource retry, failure, and stop cleanup.

## Build and test

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure
```

Benchmarks are opt-in:

```bash
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release -DBUILD_TESTING=OFF -DFLUXEL_BUILD_BENCHMARKS=ON
cmake --build build-release -j
taskset -c 0-4 ./build-release/benchmarks/bench_scheduler            # all scenarios
taskset -c 0-4 ./build-release/benchmarks/bench_scheduler large      # 64KB stream fanout/join
taskset -c 0-4 ./build-release/benchmarks/bench_scheduler complex    # 12-node two-level graph
taskset -c 0-4 ./build-release/benchmarks/bench_scheduler copy       # 256KB per-branch copy vs shared Slot
```

## Project layout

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

Each module keeps its interface in `api/<module>/<module>.hpp`, private headers in `include/<module>/`, and implementations in `src/`. Internal execution primitives are not part of the public developer API.

## Roadmap

- **Completed**: base primitives, port/node templates, static graph, single-threaded scheduler loop, and end-to-end tests.
- **Control and backpressure**: complete queue-full/backpressure policies, invocation-level cancel, deadline/timeout.
- **Observation and profiling**: trace event ring, error log, aggregate stats, latest-snapshot observation arena/Tap; hook points are already identified.
- **Lane frontend and execution optimization**: multi-lane routing by capability/mode, batch submission and completion notification, static linear-chain fusion.
- **Dynamic graphs**: edit graph definitions and rebuild a new Graph / switch versions in the control plane.
- **Heterogeneous backends**: CUDA Lane (stream/event, pinned/device memory, explicit transfers), later NPU adapters.

## Documentation

- [docs/DESIGN.md](docs/DESIGN.md) — architecture, graph semantics, port/node model, memory/Slot, scheduler responsibilities, and roadmap (English)
- [docs/DESIGN.zh-CN.md](docs/DESIGN.zh-CN.md) — Chinese version

## License

MIT License. See [LICENSE](LICENSE).
