# Fluxel Design

- Status: evolving design (matches the current early prototype)
- Languages: English | [简体中文](DESIGN.zh-CN.md)
- Scope: graph model, Job/execution contracts, memory/Slot model, key semantics, streaming buffers, scheduler responsibilities, module boundaries, and roadmap

## 1. Positioning and principles

Fluxel is a scheduler-centric dataflow runtime for heterogeneous execution resources. It aims to make types, lifetimes, parallel execution, transfers, and synchronization explicit and predictable.

Core principles:

- **Graph-first external API**: users declare processing nodes, typed input/output ports, internal node state, and edges connecting nodes.
- **Hide low-level transfer semantics**: Slot, SlotPool, ring-buffer internals, Job storage, and Completion plumbing are framework-internal.
- **Static planning first**: port layouts, slot classes, buffer capacities, Job slots, and memory pools are fixed at build/initialization time; no dynamic resizing in the hot path.
- **Keyed synchronization**: each data version carries a framework-managed key; multi-input nodes run only when all required inputs for the same key are ready.
- **Explicit heterogeneity**: CPU threads, CUDA streams, and future NPU queues are execution resources behind a common Lane contract; cross-location copies are explicit.
- **No hidden copies or synchronization**: transfers and cross-lane dependencies must be visible and observable.
- **No framework Workspace**: per-invocation temporary state is owned by the module implementation; the framework manages graph data lifetimes only.

## 2. Current implementation status

Implemented modules:

- `common`: `Error`, `DropPolicy`, fixed-capacity `RingBuffer<T>`, thread-safe `BoundedQueue<T>`.
- `memory`: `ByteSpan`/`TypedSpan`, `BufferSpec`/`SlotLayout`, `MemoryPool`/`HostMemoryPool`, `MemoryReservation`.
- `buffer`: `SlotId`, `SlotClassId`, `SlotClassSpec`, shared `Slot`, multi-class `SlotPool`.
- `execution`: `JobKey`, `JobId`, `TaskResult`, `TaskDescriptor`, `Completion`, `Job`, `JobPool`, `Lane`.
- `backend_cpu`: `CpuLane` fixed worker thread pool.

Shell modules (next work):

- `graph`: `TaskTemplate`, node instances, ports, edges, `ExecutionPlan`/`NodePlan`.
- `runtime`: single-thread `Scheduler`, JoinTable, dispatch/ready queues, Completion inbox, runtime facade.

## 3. Graph model (target)

```text
TaskTemplate (static module type)
  ├─ input ports:  fixed schema/layout per port
  ├─ output ports: fixed schema/layout per port
  ├─ callable + persistent module state
  ├─ concurrency policy (Serialized by default, or Reentrant)
  └─ Lane capability / execution mode requirements

NodeInstance
  ├─ reference to TaskTemplate
  ├─ node_id and configuration
  └─ persistent callable/state constructed once

Edge
  └─ source node/output port -> destination node/input port
```

Rules:

- Each input port has exactly one incoming edge; one output port may fan out to multiple downstream input ports.
- Initial graphs are DAGs; cycles are rejected at compile time.
- Multi-input nodes join inputs by key; all required input ports must be connected.
- Port layouts, element/buffer sizes, and capacities are static; variable-length payloads must be represented inside fixed-capacity layouts (for example with a length field) or fixed-size stream records.
- Node persistent state lives in the node callable/functor/lambda and is shared across activations. The default `Serialized` policy permits only one in-flight Job per node; `Reentrant` requires the implementation to be thread-safe.
- `Graph::compile()` validates port compatibility, key rules, Lane capabilities, and static memory requirements, producing an immutable `ExecutionPlan`.
- Each `NodePlan` records fixed port layouts/SlotClasses, input/output routing, the task descriptor, concurrency gate, and key transition rules.

## 4. Job and execution contracts

`Job` is one activation of a node for one key and is also the execution unit passed to a `Lane`.

```text
Job
  ├─ JobId, JobKey (input key)
  ├─ output key(s) derived from NodePlan key rule
  ├─ NodePlan / TaskDescriptor reference
  ├─ input Slot bindings (read-only)
  ├─ output Slot bindings (single writer, published on success)
  ├─ one-shot Completion
  └─ minimal lifecycle state, timing, and error/reason
```

Job lifecycle:

```text
(no Job while waiting in JoinTable)
  Ready ──Lane accepts──> Running ──success──> Completed
    │                        └────failure────> Failed
    └──cancel/shutdown/policy drop──> Canceled

terminal -> scheduler publishes/cleans resources -> Job slot recycled
```

Key points:

- `Completed`, `Failed`, and `Canceled` are terminal; only the scheduler mutates lifecycle state after processing a Completion event.
- Job objects have stable addresses in a fixed-capacity `JobPool`; the scheduler resets and reuses slots after terminal processing. If no Job slot is available, new work waits/backpressures.
- On success, the scheduler routes output Slot handles to downstream JoinTable/buffers, then releases the Job's own input/output references. Fan-out shares Slots read-only; downstream references keep the underlying slot alive.
- On failure, uncommitted output is not published and is released; pending downstream state for the affected key is cleaned up.
- There is no separate `TaskCall`, `WorkItem`, `DispatchRecord`, `JobSubmission`, or `BoundedJobQueue` semantic layer. Lane consumes `Job*` directly and notifies the scheduler through `CompletionSink`.
- A Job never owns node persistent state, a framework Workspace, raw memory views, or backend-specific execution context.
- Uncommitted writes are owned by the Job; node callables must not retain input/output views beyond execution completion.

### Lane and task interface

`Lane` is the backend extension contract:

- capability (CPU, CUDA, future NPU), execution concurrency, admission capacity;
- non-blocking `try_submit(Job*)`, `close()`, `drain()`;
- accepted Jobs report completion exactly once through `Job::completion().fire(...)` followed by `CompletionSink::notify(Job*)`;
- Lanes must not access a Job after notifying completion;
- backend execution context (workers, streams, events, device queues) belongs to the Lane.

`CpuLane` uses a fixed worker pool and accepts synchronous tasks. Its worker invokes the erased internal task entry, captures returned/thrown failures into `CompletionResult`, writes timing, and notifies the scheduler.

Author-facing task interface:

```cpp
TaskResult run(const Inputs& in, Outputs& out);
```

- no Workspace, key/id, ByteSpan, callable context, or execution context in the signature;
- module configuration and persistent state live in the node callable/functor/lambda;
- local temporaries, scratch buffers, and async resource lifetimes are the module's responsibility;
- the framework guarantees input/output Slot storage remains alive until real Completion;
- backend-specific execution details are handled by backend adapters, not the generic author signature;
- typed interface adaptation will be generated by the graph/TaskTemplate layer, storing the callable/context once per node rather than per Job.

## 5. Memory, Slot, and static lifetime

```text
MemoryPool
  └─ reserve(bytes, alignment) -> MemoryReservation (move-only RAII slab handle)

SlotPool
  └─ SlotClass (fixed SlotLayout + fixed capacity)
        ├─ independent slab reserved from MemoryPool
        ├─ SlotRecord[] / free stack / generation / waiters
        └─ Slot handles (shared ref-counted access)
```

- `SlotLayout` describes fixed named buffers and alignment inside one slot; `SlotPool` validates that each buffer location is supported by the chosen `MemoryPool`.
- A `SlotPool` may manage multiple classes; each class has its own slab and capacity, and classes share the same `MemoryPool` allocator. Returned slab memory is reserved once at construction and only returned when the pool is destroyed.
- `Slot` is a copyable/movable shared reference handle; copying increments the reference count, moving transfers it, and only the last release returns the slot and advances its generation.
- Slot memory is referred to as the slot's **storage** (not job Workspace). Payload synchronization remains outside SlotPool locks and is governed by single-writer publication plus Completion/consumer progress.
- v1 forbids in-place input/output overlap; cross-location transfers are explicit nodes/tasks rather than implicit copies.
- Host memory is implemented; Pinned/Device locations and location-aware reservation are future backend work.

## 6. Key semantics

Key is a framework-managed data version label used for synchronization, not developer payload.

- The external caller supplies an initial key; all sources start from the same initial key.
- The framework owns key progression via a deterministic `KeyPolicy` (for example monotonic next key), and sources get key values from the scheduler rather than hard-coding them.
- `NodePlan` declares a deterministic key transition for each node/output port (`identity` by default). When a Job is created, the scheduler computes and records both `input_key` and `output_key(s)`.
- On success, output records are tagged with the computed output key(s); downstream joins/buffers consume them under that key.
- Multiple keys may be in flight concurrently; key metadata is attached to data records/windows inside streaming buffers, not to an entire buffer or a global single current key.
- Ordinary processing nodes propagate keys by default. Any node that changes a key must document/declare the rule; the compiler/plan verifies that branches joining at the same node produce matching keys.
- A separate KeyTable is not required in the basic model: active key information lives in Job entries, JoinTable entries, and record metadata. Aggregation by key can be added later as an internal index if non-monotonic key reuse or strict key windows require it.

## 7. Streaming buffer direction (planned)

Future modules should see typed read/write interfaces instead of Slot internals:

```text
InputReader<T>
  available() / peek(range) / read(...) / consume(count)

OutputWriter<T>
  space() / reserve(count) / write(...) / commit(count)
```

- Buffers are fixed-capacity ring buffers allocated during plan initialization; no runtime resizing or dynamic-sized framework memory.
- A buffer contains multiple records/windows; each record carries framework sidecar metadata (key, sequence/position, length, flags), while typed payload remains developer-facing.
- Read/write interfaces hide ring wrap, slot/ring representation, consumer cursors, ref-counts, and key alignment.
- Downstream fan-out consumers have independent read progress; producer overwrite waits for consumer progress/Completion gating.
- Buffers may outlive individual Jobs; Jobs hold activation/lease views of a keyed window, not ownership of the entire buffer.
- Different processing branches and DL batching may require keyed windows or key groups; the design should preserve room for key ranges/groups without exposing key management to modules.
- Full/empty policies (block/drop/backpressure) are configured per edge/port; real-time workloads require bounded capacity and explicit overflow behavior.

## 8. Scheduler responsibilities (planned)

The scheduler is single-threaded for ownership of scheduling state:

- owns/coordinates fixed `JobPool`, `SlotPool`/buffer availability, JoinTable, ready/pending lists, ingress queue, and Completion inbox;
- on input arrival: insert into JoinTable `(node, key)`; when all required ports for a key are ready and resources are available, acquire a Job and output buffers, compute output key(s), and prepare dispatch;
- dispatch only when Lane capability/mode, capacity, node concurrency gate, and dependencies allow; otherwise keep work pending and retry on events;
- on Completion notification: locate the Job, apply terminal state, publish/commit or clean outputs, update downstream JoinTable/consumers, release references, recycle Job;
- on failure/cancel: roll back uncommitted output, clean pending state for the affected key, release resources;
- ingress admission/drop policies apply before Job creation; dropped input never creates a Job;
- no blocking waits inside completion handling; resource pressure becomes backpressure on JoinTable/ready state.

## 9. Module boundaries

| Module | Responsibility |
|---|---|
| `common` | errors, drop policies, fixed-capacity ring buffer and bounded queue templates |
| `memory` | byte/typed spans, static layouts, memory pools, reservations |
| `buffer` | shared slots, slot classes, slot pools |
| `execution` | Job, JobPool, Completion, Lane contract, typed task result |
| `backend_cpu` | CPU Lane implementation |
| `graph` | planned TaskTemplate/Graph/ExecutionPlan |
| `runtime` | planned Scheduler/Runtime facade |

Dependency direction: `common` and `memory` are foundational; `buffer` builds on `memory`/`common`; `execution` builds on `buffer`/`memory`/`common`; backends depend on `execution`; `graph`/`runtime` will compose them. Interfaces live in `api/<module>/<module>.hpp`; internal details stay under module-private includes.

## 10. Roadmap

1. **Graph and plan**: define `TaskTemplate`, node instances, typed ports, edges, static validation, `NodePlan`/`ExecutionPlan`.
2. **Scheduler core**: fixed Job/Slot tables, JoinTable, ingress handling, Completion inbox, minimal end-to-end CpuLane pipeline and tests.
3. **Multi-input/error/backpressure**: keyed join, fan-out, failure propagation, resource waiting, cancellation.
4. **Streaming buffers**: fixed-capacity ring buffers, record key metadata, typed read/write port interfaces, consumer cursors, explicit overflow policies.
5. **Heterogeneous backends**: CUDA Lane with streams/events, pinned/device memory, explicit transfers; NPU adapters later.
6. **Observability/codegen**: optional trace/metrics module and C++ graph export for deployment.

## 11. Non-goals for the initial version

- Dynamic graph rewiring, preemption, distributed execution, or multi-GPU orchestration.
- Dynamic-sized framework-managed memory/workspaces or runtime port resizing.
- In-place input/output aliasing and automatic hidden transfers.
- Full general-purpose DSP/GNU Radio replacement or a complete general DL compiler; future code generation targets static graph plans and known composable operators first.

## 12. License

MIT License. See [LICENSE](../LICENSE).
