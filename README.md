# Fluxel

> A scheduler-centric dataflow framework for heterogeneous execution resources: single-source keyed DAGs, typed ports, fixed-capacity slot memory, and explicit Job/Lane execution.

English | [简体中文](README.zh-CN.md)

Current stage: **core primitives, data-key/slot memory, port/node templates, and static graphs are complete** — `common`, `memory`, `buffer`, `execution`, `backend_cpu`, and `graph` are implemented and tested; the `runtime` scheduler is next.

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
- **DataKey / Slot**: `DataKey` is equality-only; `Slot` metadata strongly binds a key; the scheduler auto-generates increasing keys on source commit and nodes pass them through; a Job does not store a key.
- **Memory / SlotPool**: `Layout { bytes, alignment, location }` describes one contiguous slot unit; `SlotPool` reserves shared slot regions per layout with arbitrary key coexistence, ref-counting, generation, and key clearing on release.
- **Job / Completion / Lane**:
  - a `Job` is one node activation binding input/output `Slot` handles and a one-shot `Completion`, with no key field;
  - `CpuLane` runs synchronous Jobs on a fixed worker pool; `Lane` is the extension point for future CUDA/NPU backends.

## Current implementation

| Module | Contents | Status |
|---|---|---|
| `common` | `Error`, `DropPolicy`, `RingBuffer<T>`, `BoundedQueue<T>`, `DataKey`/`DataKeyHash` | Implemented |
| `memory` | `ByteSpan`/`TypedSpan`, `Layout`/`layout_of<T>()`, `MemoryPool`/`HostMemoryPool`, `MemoryReservation` | Implemented |
| `buffer` | `LayoutId`, `LayoutRegionSpec`, shared `Slot` (key metadata), layout-region `SlotPool` | Implemented |
| `execution` | `JobId`, `TaskResult`, `TaskDescriptor`, `Completion`, `Job`, `JobPool`, `Lane` | Implemented |
| `backend_cpu` | `CpuLane` fixed worker pool | Implemented |
| `graph` | `port.hpp`, `node.hpp`, static `Graph` (source/node connections, validation, routes, node adapter) | Implemented |
| `runtime` | Scheduler, PortEdgeBuffer, node input slots, Source lease, observation arena | Shell / next |

Tests cover common queues, memory pools, Layout/SlotPool/Slot key lifecycle, Job/JobPool/Completion/CpuLane, port templates, Node concept, static graph construction, and node execution adaptation.

## Build and test

```bash
cmake -S . -B build
cmake --build build -j
ctest --test-dir build --output-on-failure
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
└─ tests/
```

Each module keeps its interface in `api/<module>/<module>.hpp`, private headers in `include/<module>/`, and implementations in `src/`. Internal execution primitives are not part of the public developer API.

## Roadmap

- **Next**: implement the minimal single-threaded `Scheduler` — scheduler-owned `PortEdgeBuffer`s, per-node input slot arrays, Source lease auto `DataKey`, real-time `JobPool` assembly submitted to `CpuLane`, Completion routing, and end-to-end tests.
- **Control and backpressure**: queue-full policies, failure cleanup, deadline/timeout/cancel semantics, invocation-level stop.
- **Observation and streaming**: latest-snapshot observation arena, Tap/sampling, streaming record sidecar (key/seq), consumer cursors.
- **Dynamic graphs**: edit graph definitions and rebuild a new Graph / switch versions in the control plane.
- **Heterogeneous backends**: CUDA Lane (stream/event, pinned/device memory, explicit transfers), later NPU adapters.

## Documentation

- [docs/DESIGN.md](docs/DESIGN.md) — architecture, graph semantics, port/node model, memory/Slot, scheduler responsibilities, and roadmap (English)
- [docs/DESIGN.zh-CN.md](docs/DESIGN.zh-CN.md) — Chinese version

## License

MIT License. See [LICENSE](LICENSE).
