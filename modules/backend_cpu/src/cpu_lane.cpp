#include "backend_cpu/backend_cpu.hpp"

#include "common/common.hpp"

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace fluxel::backend_cpu {

    namespace {

        // 执行单个 WorkItem：填视图、捕获任务异常、写入 Completion 并通知 sink。
        void execute_work(execution::WorkItem& work, execution::CompletionSink& sink)
        {
            execution::TaskCall call;
            call.inputs = work.inputs;
            call.outputs = work.outputs;
            call.workspace = work.workspace;
            call.key = work.key;
            call.id = work.id;
            call.execution_context = nullptr; // CPU 同步任务不需要后端执行上下文。

            execution::CompletionResult result;
            result.started = std::chrono::steady_clock::now();
            try {
                execution::TaskResult task_result = work.task->fn(call, work.task->context);
                if (task_result.success) {
                    result.status = execution::CompletionStatus::Success;
                } else {
                    result.status = execution::CompletionStatus::Failed;
                    result.error = std::move(task_result.error);
                }
            } catch (const std::exception& error) {
                result.status = execution::CompletionStatus::Failed;
                result.error = error.what();
            } catch (...) {
                result.status = execution::CompletionStatus::Failed;
                result.error = "unknown exception in CPU task";
            }
            result.completed = std::chrono::steady_clock::now();

            if (work.completion->fire(std::move(result))) {
                sink.notify(work.completion);
            }
        }

    } // namespace

    struct CpuLane::State
    {
        execution::LaneId id = 0;                      ///< Lane 标识。
        execution::CompletionSink* sink = nullptr;     ///< 完成通知 sink，非拥有。
        std::size_t concurrency = 0;                   ///< worker 数 = 容量。
        common::RingBuffer<execution::WorkItem> queue; ///< 固定容量任务队列。
        std::mutex mutex;                 ///< 保护队列、在飞计数与关闭标志。
        std::condition_variable cv_work;  ///< worker 等待任务/关闭。
        std::condition_variable cv_done;  ///< drain 等待在飞任务归零。
        std::size_t in_flight = 0;        ///< 已接受但尚未完成通知的任务数。
        bool closing = false;             ///< 是否已停止接收新任务。
        std::vector<std::thread> workers; ///< worker 线程集合。

        State(execution::LaneId lane_id, std::size_t worker_count,
              execution::CompletionSink& completion_sink)
            : id(lane_id), sink(&completion_sink), concurrency(worker_count), queue(worker_count)
        {
        }

        State(const State&) = delete;
        State& operator=(const State&) = delete;

        /** @brief 停止接收新任务并唤醒所有空闲 worker。 */
        void request_close() noexcept
        {
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (closing) {
                    return;
                }
                closing = true;
            }
            cv_work.notify_all();
        }

        /** @brief join 所有已创建的 worker 线程。 */
        void join_workers() noexcept
        {
            for (std::thread& worker : workers) {
                if (worker.joinable()) {
                    worker.join();
                }
            }
        }

        /** @brief 非阻塞提交校验与入队。 */
        bool try_submit(execution::WorkItem&& work) noexcept
        {
            if (work.task == nullptr || work.task->fn == nullptr || work.completion == nullptr) {
                return false;
            }
            // CPU Lane 只接受同步任务；异步提交任务必须交给对应后端 Lane。
            if (work.task->mode != execution::ExecutionMode::Sync) {
                return false;
            }
            // CPU 上上游任务在提交前必须已真实完成；依赖 token 未 fired 时拒绝。
            for (const execution::Completion* dependency : work.dependencies) {
                if (dependency == nullptr || !dependency->fired()) {
                    return false;
                }
            }
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (closing || in_flight >= concurrency || queue.full()) {
                    return false;
                }
                if (!queue.push_back(std::move(work))) {
                    return false;
                }
                ++in_flight;
            }
            cv_work.notify_one();
            return true;
        }

        /** @brief 等待所有已接受任务完成并通知 sink。 */
        void drain()
        {
            std::unique_lock<std::mutex> lock(mutex);
            cv_done.wait(lock, [this] { return in_flight == 0; });
        }

        /** @brief worker 循环：等待任务 → 执行/上报 → 扣减在飞计数。 */
        void worker_loop()
        {
            for (;;) {
                execution::WorkItem work;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    cv_work.wait(lock, [this] { return closing || !queue.empty(); });
                    if (queue.empty()) {
                        if (closing) {
                            return;
                        }
                        continue;
                    }
                    if (!queue.pop_front(work)) {
                        continue;
                    }
                }

                execute_work(work, *sink);

                {
                    std::lock_guard<std::mutex> lock(mutex);
                    if (in_flight > 0) {
                        --in_flight;
                    }
                    if (in_flight == 0) {
                        cv_done.notify_all();
                    }
                }
            }
        }
    };

    CpuLane::CpuLane(execution::LaneId id, std::size_t worker_count,
                     execution::CompletionSink& sink)
    {
        if (worker_count == 0) {
            throw common::Error("CpuLane: worker_count must be > 0");
        }
        state_ = std::make_unique<State>(id, worker_count, sink);
        State* state = state_.get();
        try {
            state->workers.reserve(worker_count);
            for (std::size_t i = 0; i < worker_count; ++i) {
                state->workers.emplace_back([state] { state->worker_loop(); });
            }
        } catch (...) {
            // 部分线程创建失败：停止并等待已启动线程退出，避免析构期间悬垂。
            state->request_close();
            state->join_workers();
            throw;
        }
    }

    CpuLane::~CpuLane()
    {
        if (state_) {
            state_->request_close();
            state_->join_workers();
        }
    }

    execution::LaneId CpuLane::id() const noexcept { return state_->id; }

    execution::LaneCapability CpuLane::capability() const noexcept
    {
        return execution::LaneCapability::Cpu;
    }

    std::size_t CpuLane::execution_concurrency() const noexcept { return state_->concurrency; }

    bool CpuLane::supports_mode(execution::ExecutionMode mode) const noexcept
    {
        return mode == execution::ExecutionMode::Sync;
    }

    bool CpuLane::try_submit(execution::WorkItem&& work) noexcept
    {
        return state_->try_submit(std::move(work));
    }

    void CpuLane::close() noexcept { state_->request_close(); }

    void CpuLane::drain() { state_->drain(); }

} // namespace fluxel::backend_cpu
