#pragma once

#include "execution/execution.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>

namespace fluxel::backend_cpu {

    /// CPU 执行后端：worker 池 Lane，不拥有 Job/Slot，非阻塞，Job 须由调度器保活。 CPU backend:
    /// worker-pool Lane; no Job/Slot ownership; non-blocking; scheduler keeps Jobs alive.
    class CpuLane final : public execution::Lane
    {
    public:
        /// 创建并启动 worker_count 个线程，sink 须长于 Lane。 Create and start worker_count
        /// threads; sink must outlive Lane; worker_count > 0 or throws.
        CpuLane(execution::LaneId id, std::size_t worker_count, execution::CompletionSink& sink);
        /// 停止接收并等待已接受任务完成。 Stop accepting work and wait for accepted tasks to
        /// finish.
        ~CpuLane() override;

        /// 禁止拷贝：独占线程与队列。 Copying disabled: exclusively owns threads and queue.
        CpuLane(const CpuLane&) = delete;
        CpuLane& operator=(const CpuLane&) = delete;
        /// 禁止移动：worker 线程绑定队列地址。 Moving disabled: worker threads are bound to the
        /// queue address.
        CpuLane(CpuLane&&) = delete;
        CpuLane& operator=(CpuLane&&) = delete;

        /// 返回 Lane 标识。 Return the Lane identifier.
        execution::LaneId id() const noexcept override;
        /// 返回 CPU 能力。 Return the CPU capability.
        execution::LaneCapability capability() const noexcept override;
        /// 返回 worker 线程数。 Return the number of worker threads.
        std::size_t execution_concurrency() const noexcept override;
        /// 仅支持 ExecutionMode::Sync。 Only supports ExecutionMode::Sync.
        bool supports_mode(execution::ExecutionMode mode) const noexcept override;
        /// 非阻塞提交；在飞已满、已关闭或模式不匹配时返回 false。 Non-blocking submit; returns
        /// false when full, closed, or mode mismatches.
        bool try_submit(execution::Job* job) noexcept override;
        /// 关闭提交入口；已接受 Job 仍会处理并上报完成。 Close submission; accepted Jobs still run
        /// and report completion.
        void close() noexcept override;
        /// 等待所有已接受 Job 完成并通知 sink。 Wait for all accepted Jobs to complete and notify
        /// the sink.
        void drain() override;

    private:
        struct State;
        std::unique_ptr<State> state_;
    };

} // namespace fluxel::backend_cpu
