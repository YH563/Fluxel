# Fluxel

> A scheduler-centric dataflow framework for heterogeneous execution resources: static typed ports, keyed synchronization, fixed-capacity memory, explicit transfers, and unified Job/Lane execution.

English | [简体中文](README.zh-CN.md)

Current stage: **early execution primitives completed** — `common`, `memory`, `buffer`, `execution`, and `backend_cpu` are in place with tests; `graph` and `runtime` are shells that will receive the graph/plan and scheduler layers next.

## Direction

Fluxel focuses on the coupled problems of streaming dataflow runtimes:

1. **Graph-first definition**: developers declare processing nodes, typed input/output ports, internal node state, and edges between ports.
2. **Keyed synchronization**: every data version carries a framework-managed key so multi-input nodes only run after all required inputs for the same key are ready.
3. **Unified memory lifetime**: data lives in fixed-capacity slots managed by `SlotPool`/`MemoryPool`; read-only fan-out shares slots and the last reference returns storage.
4. **Heterogeneous execution**: CPU workers and GPU streams/NPU queues are exposed through the same `Lane` and `Completion` contracts.
5. **Static planning**: port layouts, buffer capacities, Job slots, and memory pools are fixed at initialization; the runtime does not grow memory dynamically in the hot path.
6. **Streaming buffers (planned)**: modules will interact with typed read/write port interfaces while ring-buffer internals, key metadata, and cursors stay hidden in the framework.

## Core model

- **Node / TaskTemplate (planned graph layer)**: static processing definition with fixed input/output port layouts, persistent callable/state, concurrency policy, and Lane capability requirements.
- **Job**: one execution activation of a node for one key. A Job is also the execution unit handed to a Lane:
  - owns input/output `Slot` handles and a one-shot `Completion`;
  - stores `JobId`, `JobKey`, node/task reference, input/output key, and minimal lifecycle/timing;
  - does **not** own Workspace, raw views, callable state, backend execution context, or a separate `WorkItem` wrapper.
- **Completion**: one-shot result envelope embedded in the Job; Lanes/workers fire it and notify the scheduler through `CompletionSink::notify(Job*)`.
- **Lane / CpuLane**: execution backend abstraction. `CpuLane` runs synchronous Jobs on a fixed worker pool; `Lane` is the extension point for future CUDA and NPU backends.
- **Memory / Slot**:
  - `MemoryPool` reserves aligned memory blocks as move-only RAII `MemoryReservation` handles;
  - `SlotLayout` describes fixed named buffers inside one slot;
  - `SlotPool` groups same-shaped slots into `SlotClass` buckets with independent slabs, free stacks, and generations;
  - `Slot` is a shared ref-count handle; the last release returns the slot to its class.
- **Task interface**:
  - author-facing interface is typed Inputs/Outputs only: `TaskResult run(const Inputs&, Outputs&)`;
  - no Workspace, key, `ByteSpan`, or context parameters in the author contract;
  - module configuration and persistent state stay in the node's callable/functor/lambda; local temporary state is managed by the module itself.
- **Key semantics (target)**:
  - the external caller supplies the initial key; all sources start with the same key;
  - the framework owns key progression with a deterministic `KeyPolicy`;
  - `NodePlan` declares each node's key transition, so the scheduler knows a Job's current key and its output key(s) before completion;
  - multiple keys may be in flight; records in future streaming buffers carry key metadata;
  - branching paths joining at the same node must produce matching keys — ordinary nodes propagate by default, while explicit key steps are validated by the plan.

## Current implementation

| Module | Contents | Status |
|---|---|---|
| `common` | `Error`, `DropPolicy`, fixed-capacity `RingBuffer<T>`, thread-safe `BoundedQueue<T>` | Implemented |
| `memory` | `ByteSpan`/`TypedSpan`, `BufferSpec`/`SlotLayout`, `MemoryPool`/`HostMemoryPool`, `MemoryReservation` | Implemented |
| `buffer` | `SlotId`, `SlotClassId`, `SlotClassSpec`, shared `Slot`, multi-class `SlotPool` | Implemented |
| `execution` | `JobKey`, `JobId`, `TaskResult`, `TaskDescriptor`, `Completion`, `Job`, `JobPool`, `Lane` | Implemented |
| `backend_cpu` | `CpuLane` fixed worker pool | Implemented |
| `graph` | Future `TaskTemplate`/graph/plan layer | Shell |
| `runtime` | Future scheduler/runtime facade | Shell |

Implemented tests cover common queues, memory/slot lifetime, Job validation and state transitions, JobPool reuse, Completion one-shot semantics, and CpuLane concurrency/closure.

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

- **Next**: implement `TaskTemplate`/`NodePlan`/`Graph` compilation and the single-thread `Scheduler` (JoinTable, JobPool, SlotPool, Completion inbox), then connect an end-to-end CpuLane pipeline.
- **Streaming layer**: fixed-capacity ring buffers with GR-style typed read/write interfaces, record key metadata, consumer cursors, and explicit backpressure policies.
- **Heterogeneous backends**: CUDA Lane with streams/events, explicit pinned/device transfers, and later NPU adapters.
- **Observability and code generation**: trace/metrics module and optional C++ graph export.

## Documentation

- [docs/DESIGN.md](docs/DESIGN.md) — architecture, execution model, key semantics, memory constraints, and roadmap (English)
- [docs/DESIGN.zh-CN.md](docs/DESIGN.zh-CN.md) — 对应中文版本

## License

MIT License. See [LICENSE](LICENSE).
