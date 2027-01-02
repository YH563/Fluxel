# Fluxel Design

- Status: evolving design (matches the current implementation)
- Languages: English | [简体中文](DESIGN.zh-CN.md)
- Scope: graph semantics, port/node model, key/slot semantics, memory and layout regions, Job/Lane contracts, scheduler responsibilities, module boundaries, and roadmap

## 1. Positioning and principles

Fluxel is a scheduler-centric dataflow framework for real-time/edge heterogeneous execution resources. It aims to make types, lifetimes, ordering, parallelism, and transfers explicit and predictable.

Core principles:

- **Single-source static DAG**: one invocation executes a single-entry acyclic graph; no multi-source time synchronization, in-graph cycles/feedback, or runtime graph rewiring.
- **Port-edge semantics**: edges connect output ports to input ports; every input port has exactly one incoming edge, and outputs may fan out.
- **Keyed synchronization**: every data version carries a `DataKey` bound to its `Slot`; a multi-input node runs only when all required inputs for the same key are ready.
- **Fixed-capacity memory**: data lives in preallocated `SlotPool` regions partitioned by `Layout`; no hot-path growth.
- **Explicit heterogeneity**: CPU threads, GPU streams, and future NPU queues share the `Lane`/`Completion` contracts; cross-location copies are explicit.
- **No framework Workspace**: per-activation temporaries and node-internal state are developer-owned; the framework manages only graph-data Slot lifetimes.
- **Minimal encapsulation**: graph, ports, and node templates stay small; the static graph itself is the runtime description, with no separate compiler/Plan artifact.

## 2. Current implementation status

Implemented:

- `common`: `Error`, `DropPolicy`, `RingBuffer<T>`, `BoundedQueue<T>` (including `wait_for_item()`), `DataKey`/`DataKeyHash`.
- `memory`: `ByteSpan`/`TypedSpan`, `Layout`/`layout_of<T>()`, `MemoryPool`/`HostMemoryPool`, `MemoryReservation`.
- `buffer`: `LayoutId`, `LayoutRegionSpec`, shared `Slot` (key metadata), layout-region `SlotPool`.
- `execution`: `JobId`, `TaskResult`, `TaskDescriptor`, `Completion`, `Job`, `JobPool`, `Lane`.
- `backend_cpu`: `CpuLane` fixed worker pool; admission is released before notification and a `notifying` counter keeps `drain()` waiting for notification completion.
- `graph`: port templates, `Node` concept, static `Graph` (source/node/port connections, validation, routes, typed execution adapter).
- `runtime`: single-threaded `Scheduler`, `SchedulerInbox`, edge queues, input slots, source commit, expected-key alignment, fan-out routing, failure/stop cleanup; the pure scheduling loop and end-to-end tests are complete.

Planned:

- observation/profiling hooks, multi-lane frontend, control/timeout/cancel semantics, dynamic graphs, and heterogeneous backends; `benchmarks/` provides opt-in Release benchmarks.

## 3. Graph semantics and static Graph

`Graph` serves as both the builder and the final read-only artifact; there is no separate IR/Plan/compiler phase:

```text
Graph
  └─ source<T>() → unique Source output port
  └─ add_node<T>(instance) → NodeHandle<T>
  └─ connect(out_port_handle, in_port_handle) → port edge
  └─ build() → validate and freeze into fixed arrays
```

Rules:

- exactly one Source, with no inputs and no Job;
- non-source nodes have at least one input port; zero outputs (sink/action nodes) are allowed;
- every input port has exactly one incoming edge; outputs may fan out to multiple downstream input ports;
- all nodes are reachable from the Source; the graph must be acyclic (Kahn topological check);
- connected port types and layouts must match;
- empty-layout `Control` ports express logical dependencies (tokens use ordinary port edges and keyed synchronization);
- a built graph is immutable; no runtime rewiring.

`build()` produces fixed arrays (`unique_ptr<T[]>`):

- `NodeInfo[]`: per-node `input_count`/`output_count`, input port `layout + queue_depth`, output port `layout + route_count + PortRef[]`, `TaskDescriptor`;
- Source output layout and routes `PortRef[]`;
- node instances are owned by `Graph` via type-erased owners, keeping `TaskDescriptor::node_state` addresses stable;
- `PortRef { node, port }` addresses ports directly; no global `EdgeId`/`QueueId`/`InputPortId`/`slot_offset`;
- no separate Plan/version/compiler type; node and port indices are assigned automatically in construction order.

## 4. Port and node templates

Port declarations:

```cpp
struct MyNode
{
    using Inputs  = fluxel::graph::Inputs<fluxel::graph::In<Frame, 2>,
                                          fluxel::graph::In<fluxel::graph::Control>>;
    using Outputs = fluxel::graph::Outputs<fluxel::graph::Out<Boxes>,
                                           fluxel::graph::Out<fluxel::graph::Control>>;

    fluxel::execution::TaskResult run(const Inputs& in, Outputs& out);
};
```

- `In<T, QueueDepth = 1>`: input port type plus default queue depth of the target port-edge buffer;
- `Out<T>`: output port type; output ports own no queue, and each downstream input port gets its own buffer on fan-out;
- `Inputs<...>` / `Outputs<...>`: template arity is port count, and template order is the internal port index;
- `PortTraits<T>::layout()` defaults to `memory::layout_of<T>()` for a single contiguous `Layout`; `Control` is specialized to an empty layout;
- runtime views `Inputs/Outputs::from_spans` are built from Slot byte spans; `get<I>()` performs typed access with size/alignment validation;
- ports have no names for now; connections use `NodeHandle<T>::in<I>()` / `out<I>()` handles, checking indices and types at compile time.

The `Node` concept checks:

- the type has `Inputs` / `Outputs` and they are `Inputs<...>` / `Outputs<...>` specializations;
- `run(const Inputs&, Outputs&) -> execution::TaskResult` exists (const member functions are allowed).

A node instance is an ordinary callable/functor:

- configuration and member state are developer-owned; the framework keeps the instance alive and generates a `TaskFn` adapter invoking `run`;
- nodes run serialized by default (one key activation per node at a time), so node-owned state needs no framework locking;
- no per-key framework Workspace; temporaries live in `run()`, and cross-activation state is node-managed;
- the adapter builds `Inputs`/`Outputs` from Job input/output Slots and converts exceptions to `TaskResult::fail`;
- the author signature contains no key, JobId, Slot, ByteSpan, or execution context.

## 5. Key and Slot semantics

- `DataKey { uint64_t value }`: the public API provides equality and hashing; single-source auto-assignment makes `value` monotonically increasing, and the scheduler compares values internally for stale/gapped keys.
- **Single-source automatic key**: the scheduler assigns the next monotonic `DataKey` when the Source commits data; internal node outputs pass through the input key by default.
- **Key strongly bound to Slot**: `Slot` metadata stores `DataKey` and `key_bound`; `bind_key()` may succeed once and is immutable after publication; slot return/reuse clears the key.
- `Job` stores no key; `PortEdgeBuffer`s, node input slots, and Job input/output bindings carry only Slot handles.
- Inputs with the same key meet in node input slots; different keys never mix.
- Single-source FIFO order is logical order; ordering within one port-edge queue is FIFO; no global order across different edges.
- Multi-source synchronization, key transformation rules, KeyScope, and KeySeq are unsupported; multi-source scenarios are merged into a single source or split into multiple invocations by upper layers.

## 6. Memory, Layout, and SlotPool

```text
MemoryPool
  └─ reserve(bytes, alignment) -> MemoryReservation (move-only RAII slab)

SlotPool
  └─ LayoutId → LayoutRegion (Layout + capacity)
        ├─ one slab reserved from MemoryPool at construction (stride * capacity)
        ├─ SlotRecord[]: storage + DataKey + generation + refcount + in_use
        └─ free stack + waiter condition variable + statistics
```

- `Layout { bytes, alignment, location }`: one slot is a single contiguous data unit; no `BufferSpec`/`SlotLayout` named buffers;
- `layout_of<T>()` yields `{sizeof(T), alignof(T), Host}` for trivially copyable types; special types can supply a custom `Layout`;
- empty `Layout{}` is a zero-byte slot for control tokens: no slab reserved, capacity still counted;
- `SlotPool` partitions memory by layout; different keys, port edges, and nodes share the same slots, never partitioned per key;
- **allocate generously, use sparsely**: `capacity` is budgeted to cover port-edge queues + node input slots + in-flight Job inputs/outputs + fan-out/slow consumers + headroom; for example, one layout used in 5 places with queue depth 1 typically reserves 10+ slots;
- `Slot` ref-counting enables shared fan-out; the last release returns the slot, clears the key, and advances generation;
- queues store only Slot handles and hold no layout storage; payloads always reside in Slot regions.

## 7. Job / Completion / Lane contracts

- **Job**: one activation of a node for one key. The scheduler acquires it from `JobPool` at dispatch time, binds the current input/output Slot handles, and submits it to a Lane; it stores no key and does not manage node-private state.
- Lifecycle: `Ready → Running → Completed/Failed`; `Canceled` before execution. After terminal handling the scheduler routes outputs, releases references, and returns the Job to `JobPool`.
- Failed Jobs publish no output. On success, output Slot handles are copied to downstream port-edge queues according to routes (fan-out shares payload/key).
- **Completion**: one-shot result envelope embedded in the Job; a Lane writes timestamps/result on actual completion and notifies the scheduler through `CompletionSink::notify(Job*)`.
- **Lane / CpuLane**: non-blocking `try_submit(Job*)`, `close()`, `drain()`; accepted Jobs report exactly once; a Lane must not access a Job after notifying. `CpuLane` runs synchronous tasks on a fixed worker pool and releases admission before notifying, with a `notifying` counter so `drain()` returns only after notifications complete. The scheduler keeps each Job alive until its completion event is processed.

## 8. Scheduler implementation (pure scheduling implemented)

`runtime` provides `Scheduler` and `SchedulerInbox`; there are no extra Config / SourceLease / callback objects. The scheduler owns all runtime state on one thread:

```text
Scheduler
  ├─ nodes_[NodeId]           compact node table: id, TaskDescriptor, input port ids, output routes
  ├─ edges_[PortId]           one fixed-capacity ring edge queue per input port (wraps common::RingBuffer<Slot>)
  ├─ input_slots_[PortId]     one input Slot slot per input port
  ├─ expected_key_[NodeId]    next expected key per node (0 = unset)
  ├─ active_job_[NodeId] / phase_[NodeId]  active Job and phase (Idle/WaitingLane/Running/Publishing)
  ├─ output_layouts_[OutPortId]  output LayoutId per output port
  ├─ pending_sources_         fixed ring of source commits waiting for queue space
  └─ SchedulerInbox           cross-thread completion/source event queue
```

- Dense global input port ids double as edge ids and index both `edges_` and `input_slots_`. Output ports have their own dense ids and flat route rows "output port -> target input port array", supporting fan-out.
- All fixed runtime arrays use `std::unique_ptr<T[]>`; cross-node references use indices; `TaskDescriptor::node_state` and `Job*` are non-owning pointers required by existing interfaces.
- **SchedulerInbox**: cross-thread ingress built on `common::BoundedQueue<Event>`; events are completions (`Job*`) or source commits (`Slot`). Workers only enqueue and wake; source producers post via `commit_source()`. Total capacity is completion limit + source capacity; overflow rejects without blocking. The scheduler uses `try_pop()` non-blockingly and `wait_for_item()` to sleep.
- **Source commit**: `acquire_source_slot()` gets a source-layout Slot from `SlotPool` for the producer to fill; `commit_source()` posts it to the inbox. The scheduler assigns a monotonic `DataKey`, calls `bind_key()`, and pushes handle copies into all source target queues once every target edge has room (`pending_sources_` preserves commit order). Source write into `SlotPool` is still one copy; zero-copy external shared-memory ingress is not implemented yet.
- **Node staging and key alignment**: only an `Idle` node pulls queue heads into input slots; for `WaitingLane/Running/Publishing` nodes, queue heads remain in the edge queues. The first received key initializes `expected_key`; equal keys fill slots, stale keys are discarded, and newer keys raise `expected_key` and release older Slots from that node's slots.
- **Dispatch**: when all input slots are ready with the same key, output Slots are acquired per output port and bound to that key; the scheduler builds Job bindings with reused scratch arrays and acquires a Job from `JobPool`. On success it clears input slots, sets `expected_key = key + 1`, enters `WaitingLane`, and tries `lane.try_submit()`; only after acceptance does it call `mark_running()` and enter `Running`.
- **Completion and routing**: on success, the scheduler first checks that every target edge queue of every output route has room, then copies output Slot handles into all targets (fan-out only increments refcounts and shares the payload). If any target is full it enters `Publishing` and retries later; only after routing completes does it call `mark_completed()`, recycle the Job, and clear `active_job`. On failure, `mark_failed()` and minimal fail-fast cleanup stop dispatch, clear inputs/edge queues, let in-flight Jobs finish, and suppress their outputs.
- **Stop**: idempotent `stop()`: stop source intake -> `lane.close()` -> `lane.drain()` -> process remaining completions (unsubmitted Jobs become `Canceled`, running Jobs finish with outputs suppressed) -> release all edge queues, input slots, pending sources, and Jobs.
- **Driving**: non-blocking `pump()` and `run_until_idle()`; background scheduler thread, callback-based completion handling, and multi-lane frontend are not implemented yet.

Timeout/cancel responsibility split (to be added later):

- scheduler: scheduling-level cancel/timeout (invocation stop, wait timeouts, logical cancellation of running Jobs with suppressed output);
- Lane/backend: whether execution can actually be stopped (synchronous CPU tasks are non-preemptive; async backends may expose cancel);
- node/upper layers: operation-level timeouts, feedback logic, and cancellation policy.

## 9. Observation and streaming direction (planned)

Pure scheduling is implemented; the following observation/profiling hooks will attach at scheduler flow points in the next stage:

- **Observation arena**: a separate fixed region outside `SlotPool`, keeping only the latest summary snapshot per channel (double buffer + version/`KeyStamp`); external reads are non-blocking and never backpressure writers; payload sampling uses explicit Tap nodes; history goes to a bounded Trace ring.
- **Streaming buffers**: fixed-capacity record rings with key/seq sidecars, consumer cursors, and overflow policies; still in design and not part of the current Slot queue model.
- **Backpressure/drop**: SPSC edge queues initially support only non-blocking push (reject new when full); real-time latest-wins uses a separate double-buffered Latest channel; lossless backpressure is implemented by upper-layer wait/retry.

## 10. Module boundaries

| Module | Responsibility |
|---|---|
| `common` | errors, drop policies, ring buffer, bounded queue, `DataKey` |
| `memory` | byte/typed spans, `Layout`/`layout_of`, memory pools, reservations |
| `buffer` | shared `Slot` (key metadata), layout-region `SlotPool` |
| `execution` | Job, JobPool, Completion, Lane contract, task results |
| `backend_cpu` | CPU Lane implementation |
| `graph` | port templates, `Node` concept, static `Graph` building/validation/routing/adapter |
| `runtime` | single-threaded scheduler, SchedulerInbox, edge queues, input slots, source commit, fan-out routing, failure/stop cleanup |

Dependency direction: `common`/`memory` are foundational; `buffer` depends on `memory`/`common`; `execution` depends on `buffer`/`memory`/`common`; `backend_cpu` depends on `execution`; `graph` depends on `memory`/`execution`/`common`; `runtime` composes `graph`/`buffer`/`execution`/backends.

## 11. Roadmap

1. **Completed**: base primitives, `DataKey` and Slot key binding, Job key removal, Layout/SlotPool redesign, port templates, `Node` concept, static graph, single-threaded scheduler loop and end-to-end tests.
2. **Control and errors**: complete queue-full/backpressure policies, invocation-level cancel, deadline/timeout.
3. **Observation and profiling**: trace event ring, error log, aggregate stats, latest-snapshot observation arena/Tap; hook points are already identified.
4. **Lane frontend and execution optimization**: multi-lane routing by capability/mode, batch submission/completion notification, static linear-chain fusion.
5. **Dynamic graphs**: edit graph definitions and rebuild a new Graph, version switching in the control plane.
6. **Heterogeneous backends**: CUDA Lane (stream/event, pinned/device memory, explicit transfers), later NPU.

## 12. Non-goals for the initial version

- Multi-source time synchronization, in-graph cycles/feedback computation, arbitrary runtime graph rewiring;
- Distributed execution, preemption, multi-GPU orchestration;
- Dynamic-sized framework-managed Workspace or runtime resizing of ports/slots;
- In-place input/output aliasing and implicit hidden transfers;
- Full general-purpose DSP/GNU Radio or DL compiler replacement.

## 13. License

MIT License. See [LICENSE](../LICENSE).
