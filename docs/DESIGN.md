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

- `common`: `Error`, `DropPolicy`, `RingBuffer<T>`, `BoundedQueue<T>`, `DataKey`/`DataKeyHash`.
- `memory`: `ByteSpan`/`TypedSpan`, `Layout`/`layout_of<T>()`, `MemoryPool`/`HostMemoryPool`, `MemoryReservation`.
- `buffer`: `LayoutId`, `LayoutRegionSpec`, shared `Slot` (key metadata), layout-region `SlotPool`.
- `execution`: `JobId`, `TaskResult`, `TaskDescriptor`, `Completion`, `Job`, `JobPool`, `Lane`.
- `backend_cpu`: `CpuLane` fixed worker pool.
- `graph`: port templates, `Node` concept, static `Graph` (source/node/port connections, validation, routes, typed execution adapter).

Shell module (next):

- `runtime`: single-threaded scheduler, port-edge buffers, node input slots, Source lease, Completion inbox, and observation arena.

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

- `DataKey { uint64_t value }`: equality and hashing only; no ordering or comparison operators.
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
- **Lane / CpuLane**: non-blocking `try_submit(Job*)`, `close()`, `drain()`; accepted Jobs report exactly once; a Lane must not access a Job after notifying. `CpuLane` runs synchronous tasks on a fixed worker pool. The scheduler keeps each Job alive until its completion event is processed.

## 8. Scheduler responsibilities and runtime state (next)

The scheduler owns all runtime state on a single thread; separate scheduler instances share no resources:

```text
Scheduler
  ├─ one PortEdgeBuffer per input port: fixed-depth FIFO of Slot handles (depth from InputPortInfo)
  ├─ per-node runtime:
  │    ├─ input_slots[port_count] (Slot handles waiting for keyed join)
  │    ├─ filled_count / pending_key / busy / active_job
  ├─ SourceLease: reserve(layout) → write payload → commit() auto DataKey + bind_key + enqueue
  ├─ CompletionInbox (thread-safe)
  └─ references to JobPool / SlotPool / Lane
```

Scheduling loop:

1. Source/upstream completion copies Slot handles along port `routes` into target port-edge buffers;
2. when a node is not busy, pop each input port head if its key matches `pending_key` into the input slot array;
3. once all input ports are filled with the same key → acquire output Slots per output layout from `SlotPool`, bind the same key → acquire a `Job` from `JobPool`, assemble it, and submit to a Lane;
4. on Completion: publish outputs along routes on success; release outputs on failure; recycle Job, clear `busy`, continue with the next key;
5. queue-full default is `RejectNew`, never blocking the scheduler thread; resource/queue waits are handled by later policies.

Timeout/cancel responsibility split:

- scheduler: scheduling-level cancel/timeout (invocation stop, wait timeouts, logical cancellation of running Jobs with suppressed output);
- Lane/backend: whether execution can actually be stopped (synchronous CPU tasks are non-preemptible; async backends may expose cancel);
- node/upper layers: operation-level timeouts, feedback logic, and cancellation policy.

## 9. Observation and streaming direction (planned)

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
| `runtime` | scheduler, port-edge buffers, node input slots, Source lease, observation arena |

Dependency direction: `common`/`memory` are foundational; `buffer` depends on `memory`/`common`; `execution` depends on `buffer`/`memory`/`common`; `backend_cpu` depends on `execution`; `graph` depends on `memory`/`execution`/`common`; `runtime` composes `graph`/`buffer`/`execution`/backends.

## 11. Roadmap

1. **Completed**: base primitives, `DataKey` and Slot key binding, Job key removal, Layout/SlotPool redesign, port templates, `Node` concept, static graph.
2. **Minimal scheduler loop**: PortEdgeBuffer, node input slot arrays, Source lease, JobPool/CpuLane real-time assembly and routing, end-to-end tests.
3. **Control and errors**: queue-full/backpressure, failure cleanup, invocation-level cancel, deadline/timeout.
4. **Observation and streaming**: observation arena/Tap, streaming record buffers and consumer cursors.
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
