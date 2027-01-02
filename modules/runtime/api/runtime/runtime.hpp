#pragma once

#include "buffer/buffer.hpp"
#include "execution/execution.hpp"
#include "graph/graph.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>

namespace fluxel::runtime {

    /// Lane 完成与源提交的统一跨线程入口。 Cross-thread inbox for completions and source commits.
    class SchedulerInbox final : public execution::CompletionSink
    {
    public:
        /// 跨线程事件：Job 完成或源 Slot 提交。 Cross-thread event: job completion or source
        /// commit.
        struct Event
        {
            enum class Kind : std::uint8_t
            {
                Completion,
                Source
            };

            Kind kind = Kind::Completion;
            execution::Job* job = nullptr;
            buffer::Slot slot;
        };

        /// 总容量为完成上限加源提交上限；均须 > 0。 Capacity is completion + source limits; both >
        /// 0.
        SchedulerInbox(std::size_t completion_capacity, std::size_t source_capacity);
        ~SchedulerInbox() override;

        SchedulerInbox(const SchedulerInbox&) = delete;
        SchedulerInbox& operator=(const SchedulerInbox&) = delete;
        SchedulerInbox(SchedulerInbox&&) = delete;
        SchedulerInbox& operator=(SchedulerInbox&&) = delete;

        /// worker 完成上报；仅入队并唤醒调度线程。 Worker completion; enqueue and wake only.
        void notify(execution::Job* job) noexcept override;
        /// 源生产者投递写好的 Slot；满时返回 false。 Post written source slot; false when full.
        bool post_source(buffer::Slot slot) noexcept;

        /// 调度线程非阻塞取事件。 Non-blocking event pop (scheduler thread).
        bool try_pop(Event& event) noexcept;
        /// 阻塞直到至少有一个事件到达。 Block until at least one event arrives.
        void wait_for_event();

        std::size_t completion_capacity() const noexcept;
        std::size_t source_capacity() const noexcept;

    private:
        struct Impl;
        std::unique_ptr<Impl> impl_;
    };

    /// 单线程调度器：持有节点/边队列/槽位表并驱动 Slot 流转。 Single-thread scheduler driving slot
    /// flow.
    class Scheduler
    {
    public:
        /// 绑定图与资源；校验图、layout、Lane 能力与 inbox 容量。 Bind graph/resources and
        /// validate.
        Scheduler(const graph::Graph& graph, buffer::SlotPool& slots, execution::JobPool& jobs,
                  execution::Lane& lane, SchedulerInbox& inbox);
        /// 析构时自动 stop，回收所有 Jobs 与 Slots。 Stops and releases all Jobs/Slots on
        /// destruction.
        ~Scheduler();

        Scheduler(const Scheduler&) = delete;
        Scheduler& operator=(const Scheduler&) = delete;
        Scheduler(Scheduler&&) = delete;
        Scheduler& operator=(Scheduler&&) = delete;

        /// 申请一个源 layout 的 Slot；耗尽或已停止返回无效句柄。 Acquire source slot; invalid if
        /// full/stopped.
        buffer::Slot acquire_source_slot();
        /// 投递写好的源 Slot；调度线程分配 key 并入队。 Post source slot; key assigned by
        /// scheduler.
        bool commit_source(buffer::Slot slot) noexcept;

        /// 非阻塞推进所有可执行流转，返回是否有进展。 Non-blocking progress; true if anything
        /// moved.
        bool pump();
        /// 处理事件直到没有在途 Job 且无立即可做工作。 Process until no running jobs and no
        /// progress.
        void run_until_idle();
        /// 停止接收、关闭并排空 Lane、回收全部资源；幂等。 Stop intake, drain Lane, release all;
        /// idempotent.
        void stop();

    private:
        struct Impl;
        std::unique_ptr<Impl> impl_;
    };

} // namespace fluxel::runtime
