#pragma once

#include "execution/execution.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>

namespace fluxel::backend_cpu {

    /**
     * @brief CPU 执行后端：固定 worker 数线程池实现的 Lane。
     *        CPU execution backend: a Lane implemented with a fixed-worker thread pool.
     *
     * 每个 worker 线程执行一个同步（ExecutionMode::Sync）Job：调用任务描述中的执行入口、
     * 捕获异常转 Failed、填写 started/completed 时间戳、fire Job 的 Completion 并通过构造
     * 时注入的 CompletionSink 通知调度器。Lane 不拥有 Job/Slot，也不阻塞等待上游/槽位；
     * execution_concurrency 与 admission_capacity 均等于 worker 数，try_submit 非阻塞、
     * 满则返回 false。Job 必须由调度器保持存活到完成事件被处理。
     * Each worker thread executes one synchronous (ExecutionMode::Sync) Job: it calls the
     * execution entry in the task descriptor, catches exceptions as Failed, fills the
     * started/completed timestamps, fires the Job's Completion, and notifies the scheduler
     * through the CompletionSink injected at construction. The Lane does not own Jobs/Slots
     * and does not block waiting for upstream data/slots; both execution_concurrency and
     * admission_capacity equal the worker count, try_submit is non-blocking and returns false
     * when full. Jobs must be kept alive by the scheduler until the completion event is
     * processed.
     */
    class CpuLane final : public execution::Lane
    {
    public:
        /**
         * @brief 创建 CPU Lane 并启动固定数量的 worker 线程。
         *        Create the CPU Lane and start a fixed number of worker threads.
         * @param id Lane 标识。
         *           Lane identifier.
         * @param worker_count 同时执行的 worker 线程数，必须 > 0。
         *                     Number of concurrently executing worker threads; must be > 0.
         * @param sink 完成通知 sink，生命周期必须长于本 Lane。
         *             Completion notification sink; must outlive this Lane.
         * @throws common::Error worker_count 为 0 或线程创建失败。
         *         Throws if worker_count is 0 or thread creation fails.
         */
        CpuLane(execution::LaneId id, std::size_t worker_count, execution::CompletionSink& sink);
        /**
         * @brief 停止接收并等待已接受任务完成/线程退出。
         *        Stop accepting new work and wait for accepted tasks to finish/threads to exit.
         */
        ~CpuLane() override;

        /**
         * @brief 禁止拷贝：Lane 独占线程与队列。
         *        Copying is disabled: the Lane exclusively owns threads and the queue.
         */
        CpuLane(const CpuLane&) = delete;
        CpuLane& operator=(const CpuLane&) = delete;
        /**
         * @brief 禁止移动：worker 线程与队列地址绑定。
         *        Moving is disabled: worker threads are bound to the queue address.
         */
        CpuLane(CpuLane&&) = delete;
        CpuLane& operator=(CpuLane&&) = delete;

        /**
         * @brief 返回 Lane 标识。
         *        Return the Lane identifier.
         */
        execution::LaneId id() const noexcept override;
        /**
         * @brief 返回 CPU 能力。
         *        Return the CPU capability.
         */
        execution::LaneCapability capability() const noexcept override;
        /**
         * @brief 返回 worker 线程数。
         *        Return the number of worker threads.
         */
        std::size_t execution_concurrency() const noexcept override;
        /**
         * @brief CPU Lane 只支持 ExecutionMode::Sync。
         *        The CPU Lane only supports ExecutionMode::Sync.
         */
        bool supports_mode(execution::ExecutionMode mode) const noexcept override;
        /**
         * @brief 非阻塞提交；在飞已满、已关闭或模式不匹配时返回 false。
         *        Non-blocking submit; returns false when in-flight work is full, closed, or the
         *        mode does not match.
         */
        bool try_submit(execution::Job* job) noexcept override;
        /**
         * @brief 关闭提交入口；已接受的 Job 仍会被 worker 处理并上报完成。
         *        Close the submission entry; accepted Jobs are still processed by workers and
         *        report completion.
         */
        void close() noexcept override;
        /**
         * @brief 等待所有已接受的 Job 完成并通知 sink。
         *        Wait for all accepted Jobs to complete and notify the sink.
         */
        void drain() override;

    private:
        struct State;
        std::unique_ptr<State> state_;
    };

} // namespace fluxel::backend_cpu
