#include "runtime/runtime.hpp"

#include "common/common.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>

namespace fluxel::runtime {

    // 固定容量 Slot 句柄边队列；仅调度线程访问。 Fixed-capacity edge queue; scheduler-thread only.
    class EdgeQueue
    {
    public:
        EdgeQueue() = default;
        EdgeQueue(const EdgeQueue&) = delete;
        EdgeQueue& operator=(const EdgeQueue&) = delete;

        void init(std::uint32_t capacity) { ring_.emplace(capacity); }

        bool empty() const noexcept { return ring_->empty(); }
        bool full() const noexcept { return ring_->full(); }
        std::uint32_t size() const noexcept { return static_cast<std::uint32_t>(ring_->size()); }

        bool push(const buffer::Slot& slot) noexcept
        {
            if (ring_->full()) {
                return false;
            }
            return ring_->push_back(buffer::Slot(slot));
        }

        bool pop(buffer::Slot& out) noexcept { return ring_->pop_front(out); }

        const buffer::Slot& front() const noexcept { return ring_->front(); }

        void clear() noexcept { ring_->clear(); }

    private:
        std::optional<common::RingBuffer<buffer::Slot>> ring_;
    };

    struct SchedulerInbox::Impl
    {
        std::unique_ptr<common::BoundedQueue<Event>> queue;
        std::size_t completion_capacity = 0;
        std::size_t source_capacity = 0;
    };

    SchedulerInbox::SchedulerInbox(std::size_t completion_capacity, std::size_t source_capacity)
    {
        if (completion_capacity > std::numeric_limits<std::size_t>::max() - source_capacity) {
            throw common::Error("SchedulerInbox: capacity overflow");
        }
        impl_ = std::make_unique<Impl>();
        impl_->completion_capacity = completion_capacity;
        impl_->source_capacity = source_capacity;
        impl_->queue = std::make_unique<common::BoundedQueue<Event>>(
            completion_capacity + source_capacity, common::DropPolicy::Block);
    }

    SchedulerInbox::~SchedulerInbox() = default;

    void SchedulerInbox::notify(execution::Job* job) noexcept
    {
        if (job == nullptr) {
            return;
        }
        Event event;
        event.kind = Event::Kind::Completion;
        event.job = job;
        (void)impl_->queue->try_push(std::move(event));
    }

    bool SchedulerInbox::post_source(buffer::Slot slot) noexcept
    {
        Event event;
        event.kind = Event::Kind::Source;
        event.slot = std::move(slot);
        return impl_->queue->try_push(std::move(event)).accepted;
    }

    bool SchedulerInbox::try_pop(Event& event) noexcept
    {
        return impl_->queue->try_pop(event);
    }

    void SchedulerInbox::wait_for_event() { impl_->queue->wait_for_item(); }

    std::size_t SchedulerInbox::completion_capacity() const noexcept
    {
        return impl_->completion_capacity;
    }

    std::size_t SchedulerInbox::source_capacity() const noexcept { return impl_->source_capacity; }

    struct Scheduler::Impl
    {
        // 节点调度阶段：空闲/等 Lane/执行中/输出待发布。 Node phase: idle/waiting lane/running/publishing.
        enum class Phase : std::uint8_t
        {
            Idle,
            WaitingLane,
            Running,
            Publishing
        };

        // 节点紧凑静态信息与路由表。 Compact per-node static info and route table.
        struct NodeRuntime
        {
            graph::NodeId id = 0;
            execution::TaskDescriptor task{};
            std::uint32_t input_count = 0;
            std::unique_ptr<std::uint32_t[]> input_ports;
            std::uint32_t output_count = 0;
            std::uint32_t output_base = 0;
            std::unique_ptr<std::uint32_t[]> route_begin;
            std::unique_ptr<std::uint32_t[]> route_targets;
        };

        const graph::Graph* graph = nullptr;
        buffer::SlotPool* slots = nullptr;
        execution::JobPool* jobs = nullptr;
        execution::Lane* lane = nullptr;
        SchedulerInbox* inbox = nullptr;

        std::unique_ptr<NodeRuntime[]> nodes;
        std::uint32_t node_count = 0;

        std::unique_ptr<EdgeQueue[]> edges;
        std::uint32_t input_port_count = 0;
        std::unique_ptr<buffer::Slot[]> input_slots;
        std::unique_ptr<std::uint32_t[]> port_owner;

        std::unique_ptr<common::DataKey[]> expected_key;
        std::unique_ptr<execution::Job*[]> active_job;
        std::unique_ptr<Phase[]> phase;

        std::unique_ptr<buffer::LayoutId[]> output_layouts;
        std::uint32_t output_port_count = 0;

        std::unique_ptr<std::uint32_t[]> source_targets;
        std::uint32_t source_target_count = 0;
        buffer::LayoutId source_layout_id{};

        std::unique_ptr<execution::JobPortBinding[]> input_bindings;
        std::unique_ptr<execution::JobPortBinding[]> output_bindings;

        std::unique_ptr<common::RingBuffer<buffer::Slot>> pending_sources;
        std::uint64_t next_key = 1;

        bool failed = false;
        bool stopped = false;
        std::atomic<bool> accepting_source{true};

        Impl(const graph::Graph& graph_ref, buffer::SlotPool& slot_pool,
             execution::JobPool& job_pool, execution::Lane& execution_lane,
             SchedulerInbox& scheduler_inbox)
            : graph(&graph_ref), slots(&slot_pool), jobs(&job_pool), lane(&execution_lane),
              inbox(&scheduler_inbox)
        {
            build();
        }

        void build()
        {
            if (!graph->built()) {
                throw common::Error("Scheduler: graph must be built");
            }
            node_count = graph->node_count();
            if (node_count == 0) {
                throw common::Error("Scheduler: graph has no nodes");
            }
            if (inbox->completion_capacity() < jobs->capacity()) {
                throw common::Error("Scheduler: inbox completion capacity is too small");
            }

            const auto source_layout = slots->find_layout(graph->source_layout());
            if (!source_layout.has_value()) {
                throw common::Error("Scheduler: source layout is missing in SlotPool");
            }
            source_layout_id = *source_layout;
            if (inbox->source_capacity() < slots->capacity(source_layout_id)) {
                throw common::Error("Scheduler: inbox source capacity is too small");
            }
            pending_sources =
                std::make_unique<common::RingBuffer<buffer::Slot>>(slots->capacity(source_layout_id));

            nodes = std::make_unique<NodeRuntime[]>(node_count);
            std::uint32_t total_inputs = 0;
            std::uint32_t total_outputs = 0;
            std::uint32_t max_inputs = 0;
            std::uint32_t max_outputs = 0;

            for (std::uint32_t i = 0; i < node_count; ++i) {
                const graph::NodeInfo& info = graph->node(i);
                if (info.input_count == 0 || info.task.fn == nullptr) {
                    throw common::Error("Scheduler: invalid node info");
                }
                if (!lane->supports_mode(info.task.mode)) {
                    throw common::Error("Scheduler: Lane does not support node execution mode");
                }
                NodeRuntime& node = nodes[i];
                node.id = i;
                node.task = info.task;
                node.input_count = info.input_count;
                node.output_count = info.output_count;
                total_inputs += info.input_count;
                total_outputs += info.output_count;
                max_inputs = std::max(max_inputs, info.input_count);
                max_outputs = std::max(max_outputs, info.output_count);
            }

            input_port_count = total_inputs;
            output_port_count = total_outputs;
            edges = std::make_unique<EdgeQueue[]>(input_port_count);
            input_slots = std::make_unique<buffer::Slot[]>(input_port_count);
            port_owner = std::make_unique<std::uint32_t[]>(input_port_count);
            expected_key = std::make_unique<common::DataKey[]>(node_count);
            active_job = std::make_unique<execution::Job*[]>(node_count);
            phase = std::make_unique<Phase[]>(node_count);
            if (output_port_count != 0) {
                output_layouts = std::make_unique<buffer::LayoutId[]>(output_port_count);
            }
            input_bindings = std::make_unique<execution::JobPortBinding[]>(
                std::max<std::uint32_t>(max_inputs, 1));
            output_bindings = std::make_unique<execution::JobPortBinding[]>(
                std::max<std::uint32_t>(max_outputs, 1));

            for (std::uint32_t i = 0; i < node_count; ++i) {
                active_job[i] = nullptr;
                phase[i] = Phase::Idle;
                expected_key[i] = common::DataKey{};
            }

            std::uint32_t input_cursor = 0;
            std::uint32_t output_cursor = 0;
            for (std::uint32_t i = 0; i < node_count; ++i) {
                const graph::NodeInfo& info = graph->node(i);
                NodeRuntime& node = nodes[i];
                node.input_ports = std::make_unique<std::uint32_t[]>(node.input_count);
                for (std::uint32_t p = 0; p < node.input_count; ++p) {
                    const std::uint32_t port_id = input_cursor++;
                    node.input_ports[p] = port_id;
                    port_owner[port_id] = i;
                    edges[port_id].init(info.inputs[p].queue_depth);
                }
                node.output_base = output_cursor;
                for (std::uint32_t p = 0; p < node.output_count; ++p) {
                    const auto layout_id = slots->find_layout(info.outputs[p].layout);
                    if (!layout_id.has_value()) {
                        throw common::Error("Scheduler: output layout is missing in SlotPool");
                    }
                    output_layouts[output_cursor + p] = *layout_id;
                }
                output_cursor += node.output_count;
            }

            for (std::uint32_t i = 0; i < node_count; ++i) {
                const graph::NodeInfo& info = graph->node(i);
                NodeRuntime& node = nodes[i];
                node.route_begin = std::make_unique<std::uint32_t[]>(node.output_count + 1);
                node.route_begin[0] = 0;
                std::uint32_t route_total = 0;
                for (std::uint32_t p = 0; p < node.output_count; ++p) {
                    route_total += info.outputs[p].route_count;
                    node.route_begin[p + 1] = route_total;
                }
                if (route_total != 0) {
                    node.route_targets = std::make_unique<std::uint32_t[]>(route_total);
                }
                for (std::uint32_t p = 0; p < node.output_count; ++p) {
                    for (std::uint32_t r = 0; r < info.outputs[p].route_count; ++r) {
                        const graph::PortRef& target = info.outputs[p].routes[r];
                        if (target.node >= node_count ||
                            target.port >= nodes[target.node].input_count) {
                            throw common::Error("Scheduler: invalid output route target");
                        }
                        node.route_targets[node.route_begin[p] + r] =
                            nodes[target.node].input_ports[target.port];
                    }
                }
            }

            const auto source_routes = graph->source_routes();
            source_target_count = static_cast<std::uint32_t>(source_routes.size());
            if (source_target_count != 0) {
                source_targets = std::make_unique<std::uint32_t[]>(source_target_count);
                for (std::uint32_t i = 0; i < source_target_count; ++i) {
                    const graph::PortRef& target = source_routes[i];
                    if (target.node >= node_count ||
                        target.port >= nodes[target.node].input_count) {
                        throw common::Error("Scheduler: invalid source route target");
                    }
                    source_targets[i] = nodes[target.node].input_ports[target.port];
                }
            }
        }

        // 源发布：全部目标边有空位才一次性写入。 Publish source only when all target edges have room.
        bool try_publish_source()
        {
            if (pending_sources->empty()) {
                return false;
            }
            for (std::uint32_t i = 0; i < source_target_count; ++i) {
                if (edges[source_targets[i]].full()) {
                    return false;
                }
            }
            buffer::Slot& source_slot = pending_sources->front();
            const common::DataKey key{next_key++};
            source_slot.bind_key(key);
            for (std::uint32_t i = 0; i < source_target_count; ++i) {
                edges[source_targets[i]].push(source_slot);
            }
            buffer::Slot published;
            pending_sources->pop_front(published);
            return true;
        }

        // 检查节点：忙时不取队头；对齐 expected_key 后凑齐才派发。 Busy blocks staging; align key then dispatch.
        bool try_node(std::uint32_t n)
        {
            if (phase[n] != Phase::Idle) {
                return false;
            }
            NodeRuntime& node = nodes[n];
            bool progressed = false;

            for (;;) {
                bool restart = false;
                for (std::uint32_t i = 0; i < node.input_count; ++i) {
                    const std::uint32_t port = node.input_ports[i];
                    if (input_slots[port].valid()) {
                        continue;
                    }
                    EdgeQueue& queue = edges[port];
                    while (!input_slots[port].valid() && !queue.empty()) {
                        const buffer::Slot& head = queue.front();
                        if (!head.has_key()) {
                            throw common::Error("Scheduler: queued slot has no key");
                        }
                        const common::DataKey head_key = head.key();
                        if (expected_key[n].value == 0) {
                            expected_key[n] = head_key;
                        }
                        if (head_key.value < expected_key[n].value) {
                            buffer::Slot discarded;
                            queue.pop(discarded);
                            progressed = true;
                            restart = true;
                            break;
                        }
                        if (head_key.value > expected_key[n].value) {
                            expected_key[n] = head_key;
                            for (std::uint32_t j = 0; j < node.input_count; ++j) {
                                const std::uint32_t other = node.input_ports[j];
                                if (input_slots[other].valid() &&
                                    input_slots[other].key().value < head_key.value) {
                                    input_slots[other].release();
                                    progressed = true;
                                }
                            }
                            restart = true;
                            break;
                        }
                        buffer::Slot moved;
                        queue.pop(moved);
                        input_slots[port] = std::move(moved);
                        progressed = true;
                        break;
                    }
                    if (restart) {
                        break;
                    }
                }
                if (!restart) {
                    break;
                }
            }

            if (expected_key[n].value == 0) {
                return progressed;
            }
            for (std::uint32_t i = 0; i < node.input_count; ++i) {
                const buffer::Slot& slot = input_slots[node.input_ports[i]];
                if (!slot.valid() || slot.key() != expected_key[n]) {
                    return progressed;
                }
            }
            return dispatch_node(n) || progressed;
        }

        // 派发：申请输出 Slot、绑定 key、组装 Job 并提交。 Dispatch: output slots, Job assembly and submit.
        bool dispatch_node(std::uint32_t n)
        {
            NodeRuntime& node = nodes[n];
            const common::DataKey key = expected_key[n];
            if (key.value == 0) {
                return false;
            }

            std::uint32_t acquired = 0;
            for (std::uint32_t p = 0; p < node.output_count; ++p) {
                const std::uint32_t out_port = node.output_base + p;
                buffer::Slot out = slots->try_acquire(output_layouts[out_port]);
                if (!out.valid()) {
                    for (std::uint32_t j = 0; j < acquired; ++j) {
                        output_bindings[j].slot.release();
                        output_bindings[j].port_index = 0;
                    }
                    return false;
                }
                out.bind_key(key);
                output_bindings[p].port_index = p;
                output_bindings[p].slot = std::move(out);
                ++acquired;
            }

            for (std::uint32_t i = 0; i < node.input_count; ++i) {
                input_bindings[i].port_index = i;
                input_bindings[i].slot = input_slots[node.input_ports[i]];
            }

            execution::Job* job = jobs->try_acquire(
                &node.task, node.id,
                std::span<const execution::JobPortBinding>(input_bindings.get(), node.input_count),
                std::span<const execution::JobPortBinding>(output_bindings.get(),
                                                           node.output_count),
                std::chrono::steady_clock::now());

            if (job == nullptr) {
                for (std::uint32_t i = 0; i < node.input_count; ++i) {
                    input_bindings[i].slot.release();
                    input_bindings[i].port_index = 0;
                }
                for (std::uint32_t p = 0; p < node.output_count; ++p) {
                    output_bindings[p].slot.release();
                    output_bindings[p].port_index = 0;
                }
                return false;
            }

            for (std::uint32_t i = 0; i < node.input_count; ++i) {
                input_bindings[i].slot.release();
                input_bindings[i].port_index = 0;
                input_slots[node.input_ports[i]].release();
            }
            for (std::uint32_t p = 0; p < node.output_count; ++p) {
                output_bindings[p].slot.release();
                output_bindings[p].port_index = 0;
            }

            expected_key[n] = common::DataKey{key.value + 1};
            active_job[n] = job;
            phase[n] = Phase::WaitingLane;
            (void)try_submit_node(n);
            return true;
        }

        // Lane 提交：先 try_submit 成功再标记 Running。 Submit to Lane, then mark Running.
        bool try_submit_node(std::uint32_t n)
        {
            if (phase[n] != Phase::WaitingLane) {
                return false;
            }
            execution::Job* job = active_job[n];
            if (job == nullptr) {
                return false;
            }
            if (!lane->try_submit(job)) {
                return false;
            }
            job->mark_running(std::chrono::steady_clock::now());
            phase[n] = Phase::Running;
            return true;
        }

        // 输出路由：全部目标边有空位才推送句柄，fanout 共享 Slot。 Route outputs atomically; fanout shares Slot.
        bool try_publish_outputs(std::uint32_t n)
        {
            execution::Job* job = active_job[n];
            if (job == nullptr) {
                return false;
            }
            NodeRuntime& node = nodes[n];
            for (std::uint32_t p = 0; p < node.output_count; ++p) {
                const std::uint32_t begin = node.route_begin[p];
                const std::uint32_t end = node.route_begin[p + 1];
                for (std::uint32_t r = begin; r < end; ++r) {
                    if (edges[node.route_targets[r]].full()) {
                        return false;
                    }
                }
            }
            for (std::uint32_t p = 0; p < node.output_count; ++p) {
                const execution::JobPortBinding* binding = job->output(p);
                if (binding == nullptr) {
                    throw common::Error("Scheduler: missing job output binding");
                }
                const std::uint32_t begin = node.route_begin[p];
                const std::uint32_t end = node.route_begin[p + 1];
                for (std::uint32_t r = begin; r < end; ++r) {
                    edges[node.route_targets[r]].push(binding->slot);
                }
            }
            const execution::CompletionResult& result = job->completion().result();
            job->mark_completed(result.started, result.completed);
            jobs->release(job);
            active_job[n] = nullptr;
            phase[n] = Phase::Idle;
            return true;
        }

        // 完成处理：成功则路由输出，失败进入 fail-fast。 Completion: route on success, fail-fast on error.
        void handle_completion(execution::Job* job)
        {
            if (job == nullptr) {
                return;
            }
            const std::uint64_t raw_node = job->node_id();
            if (raw_node >= node_count) {
                return;
            }
            const std::uint32_t n = static_cast<std::uint32_t>(raw_node);
            if (active_job[n] != job) {
                return;
            }
            if (failed) {
                finalize_job(n);
                return;
            }
            const execution::CompletionResult result = job->completion().result();
            if (result.status == execution::CompletionStatus::Failed) {
                job->mark_failed(result.error, result.started, result.completed);
                fail_fast(n);
                return;
            }
            if (phase[n] == Phase::Running) {
                if (!try_publish_outputs(n)) {
                    phase[n] = Phase::Publishing;
                }
            }
        }

        // 收尾节点在途 Job（取消或抑制输出）。 Finalize active Job (cancel or suppress outputs).
        void finalize_job(std::uint32_t n)
        {
            execution::Job* job = active_job[n];
            if (job == nullptr) {
                return;
            }
            if (job->state() == execution::JobState::Ready) {
                job->mark_canceled("scheduler stopped", std::chrono::steady_clock::now());
            } else if (job->state() == execution::JobState::Running) {
                if (job->completion().fired()) {
                    const execution::CompletionResult& result = job->completion().result();
                    if (result.status == execution::CompletionStatus::Success) {
                        job->mark_completed(result.started, result.completed);
                    } else {
                        job->mark_failed(result.error, result.started, result.completed);
                    }
                } else {
                    const auto now = std::chrono::steady_clock::now();
                    job->mark_failed("scheduler stopped", now, now);
                }
            }
            jobs->release(job);
            active_job[n] = nullptr;
            phase[n] = Phase::Idle;
        }

        // 最小 fail-fast：停止派发，清理输入/队列，保留在途 Job 等待完成。 Minimal fail-fast cleanup.
        void fail_fast(std::uint32_t failed_node)
        {
            failed = true;
            accepting_source.store(false);

            execution::Job* failed_job = active_job[failed_node];
            if (failed_job != nullptr) {
                jobs->release(failed_job);
                active_job[failed_node] = nullptr;
                phase[failed_node] = Phase::Idle;
            }
            pending_sources->clear();
            for (std::uint32_t p = 0; p < input_port_count; ++p) {
                input_slots[p].release();
                edges[p].clear();
            }
            for (std::uint32_t n = 0; n < node_count; ++n) {
                if (active_job[n] == nullptr) {
                    continue;
                }
                if (phase[n] == Phase::WaitingLane) {
                    execution::Job* job = active_job[n];
                    job->mark_canceled("scheduler failed", std::chrono::steady_clock::now());
                    jobs->release(job);
                    active_job[n] = nullptr;
                    phase[n] = Phase::Idle;
                } else if (phase[n] == Phase::Publishing) {
                    finalize_job(n);
                }
            }
        }

        // 非阻塞推进事件、源发布与节点状态机。 Non-blocking event/source/node progress.
        bool pump()
        {
            bool any_progress = false;
            for (;;) {
                bool progressed = false;
                SchedulerInbox::Event event;
                while (inbox->try_pop(event)) {
                    progressed = true;
                    any_progress = true;
                    if (event.kind == SchedulerInbox::Event::Kind::Completion) {
                        handle_completion(event.job);
                    } else if (!failed) {
                        (void)pending_sources->push_back(std::move(event.slot));
                    } else {
                        event.slot.release();
                    }
                }

                if (!failed) {
                    while (try_publish_source()) {
                        progressed = true;
                        any_progress = true;
                    }
                    for (std::uint32_t n = 0; n < node_count; ++n) {
                        switch (phase[n]) {
                            case Phase::Idle:
                                if (try_node(n)) {
                                    progressed = true;
                                    any_progress = true;
                                }
                                break;
                            case Phase::WaitingLane:
                                if (try_submit_node(n)) {
                                    progressed = true;
                                    any_progress = true;
                                }
                                break;
                            case Phase::Publishing:
                                if (try_publish_outputs(n)) {
                                    progressed = true;
                                    any_progress = true;
                                }
                                break;
                            case Phase::Running:
                                break;
                        }
                    }
                }

                if (!progressed) {
                    break;
                }
            }
            return any_progress;
        }

        bool has_running() const noexcept
        {
            for (std::uint32_t n = 0; n < node_count; ++n) {
                if (phase[n] == Phase::Running) {
                    return true;
                }
            }
            return false;
        }

        // 释放队列、槽位与残留源提交。 Release queues, slots and leftover source commits.
        void release_all()
        {
            pending_sources->clear();
            for (std::uint32_t p = 0; p < input_port_count; ++p) {
                input_slots[p].release();
                edges[p].clear();
            }
            SchedulerInbox::Event event;
            while (inbox->try_pop(event)) {
                if (event.kind == SchedulerInbox::Event::Kind::Source) {
                    event.slot.release();
                }
            }
        }
    };

    Scheduler::Scheduler(const graph::Graph& graph, buffer::SlotPool& slots,
                         execution::JobPool& jobs, execution::Lane& lane, SchedulerInbox& inbox)
    {
        impl_ = std::make_unique<Impl>(graph, slots, jobs, lane, inbox);
    }

    Scheduler::~Scheduler()
    {
        if (impl_ != nullptr) {
            stop();
        }
    }

    buffer::Slot Scheduler::acquire_source_slot()
    {
        if (!impl_->accepting_source.load() || impl_->stopped) {
            return {};
        }
        return impl_->slots->try_acquire(impl_->source_layout_id);
    }

    bool Scheduler::commit_source(buffer::Slot slot) noexcept
    {
        if (!impl_->accepting_source.load()) {
            return false;
        }
        return impl_->inbox->post_source(std::move(slot));
    }

    bool Scheduler::pump()
    {
        if (impl_->stopped) {
            return false;
        }
        return impl_->pump();
    }

    void Scheduler::run_until_idle()
    {
        for (;;) {
            const bool progressed = pump();
            const bool running = impl_->has_running();
            if (!running) {
                if (!progressed) {
                    return;
                }
                continue;
            }
            impl_->inbox->wait_for_event();
        }
    }

    void Scheduler::stop()
    {
        if (impl_->stopped) {
            return;
        }
        impl_->stopped = true;
        impl_->accepting_source.store(false);

        impl_->lane->close();
        impl_->lane->drain();

        SchedulerInbox::Event event;
        while (impl_->inbox->try_pop(event)) {
            if (event.kind == SchedulerInbox::Event::Kind::Source) {
                event.slot.release();
                continue;
            }
            execution::Job* job = event.job;
            if (job == nullptr) {
                continue;
            }
            const std::uint64_t raw_node = job->node_id();
            if (raw_node < impl_->node_count && impl_->active_job[raw_node] == job) {
                impl_->finalize_job(static_cast<std::uint32_t>(raw_node));
            }
        }
        for (std::uint32_t n = 0; n < impl_->node_count; ++n) {
            if (impl_->active_job[n] != nullptr) {
                impl_->finalize_job(n);
            }
        }
        impl_->release_all();
    }

} // namespace fluxel::runtime
