#pragma once

#include "execution/execution.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>

namespace fluxel::backend_cpu {

    /**
     * @brief CPU 执行后端：固定 worker 数线程池实现的 Lane。
     *
     * 每个 worker 线程执行一个同步（ExecutionMode::Sync）Job：调用任务描述中的执行入口、
     * 捕获异常转 Failed、填写 started/completed 时间戳、fire Job 的 Completion 并通过构造
     * 时注入的 CompletionSink 通知调度器。Lane 不拥有 Job/Slot，也不阻塞等待上游/槽位；
     * execution_concurrency 与 admission_capacity 均等于 worker 数，try_submit 非阻塞、
     * 满则返回 false。Job 必须由调度器保持存活到完成事件被处理。
     */
    class CpuLane final : public execution::Lane
    {
    public:
        /**
         * @brief 创建 CPU Lane 并启动固定数量的 worker 线程。
         * @param id Lane 标识。
         * @param worker_count 同时执行的 worker 线程数，必须 > 0。
         * @param sink 完成通知 sink，生命周期必须长于本 Lane。
         * @throws common::Error worker_count 为 0 或线程创建失败。
         */
        CpuLane(execution::LaneId id, std::size_t worker_count, execution::CompletionSink& sink);
        /** @brief 停止接收并等待已接受任务完成/线程退出。 */
        ~CpuLane() override;

        /** @brief 禁止拷贝：Lane 独占线程与队列。 */
        CpuLane(const CpuLane&) = delete;
        CpuLane& operator=(const CpuLane&) = delete;
        /** @brief 禁止移动：worker 线程与队列地址绑定。 */
        CpuLane(CpuLane&&) = delete;
        CpuLane& operator=(CpuLane&&) = delete;

        /** @brief 返回 Lane 标识。 */
        execution::LaneId id() const noexcept override;
        /** @brief 返回 CPU 能力。 */
        execution::LaneCapability capability() const noexcept override;
        /** @brief 返回 worker 线程数。 */
        std::size_t execution_concurrency() const noexcept override;
        /** @brief CPU Lane 只支持 ExecutionMode::Sync。 */
        bool supports_mode(execution::ExecutionMode mode) const noexcept override;
        /** @brief 非阻塞提交；在飞已满、已关闭或模式不匹配时返回 false。 */
        bool try_submit(execution::Job* job) noexcept override;
        /** @brief 关闭提交入口；已接受的 Job 仍会被 worker 处理并上报完成。 */
        void close() noexcept override;
        /** @brief 等待所有已接受的 Job 完成并通知 sink。 */
        void drain() override;

    private:
        struct State;
        std::unique_ptr<State> state_;
    };

} // namespace fluxel::backend_cpu
