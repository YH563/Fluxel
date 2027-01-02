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

        // 执行单个 Job：调用任务入口并记录结果与时间戳（不上报）。 Run a Job: call entry, record
        // result/timestamps (no notify).
        execution::CompletionResult execute_job(execution::Job* job)
        {
            execution::CompletionResult result;
            result.started = std::chrono::steady_clock::now();
            try {
                const execution::TaskDescriptor* task = job->task();
                execution::TaskResult task_result = task->fn(*job, task->node_state);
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
            return result;
        }

    } // namespace

    struct CpuLane::State
    {
        execution::LaneId id = 0;
        execution::CompletionSink* sink = nullptr; ///< 完成 sink，非拥有。 Non-owning sink.
        std::size_t concurrency = 0;               ///< worker 数 = 容量。 Workers = capacity.
        common::RingBuffer<execution::Job*> queue;
        std::mutex mutex; ///< 保护队列、在飞与关闭标志。 Protects queue, in-flight, closing.
        std::condition_variable cv_work; ///< 等待任务/关闭。 Waits for tasks/shutdown.
        std::condition_variable cv_done; ///< 等待在飞归零。 Waits for in-flight zero.
        std::size_t in_flight = 0; ///< 已接受未完成任务。 Accepted, unfinished tasks.
        std::size_t notifying = 0; ///< 已执行完、正在通知 sink。 Executed, notifying sink.
        bool closing = false;
        std::vector<std::thread> workers;

        State(execution::LaneId lane_id, std::size_t worker_count,
              execution::CompletionSink& completion_sink)
            : id(lane_id), sink(&completion_sink), concurrency(worker_count), queue(worker_count)
        {
        }

        State(const State&) = delete;
        State& operator=(const State&) = delete;

        /// 停止接收新任务并唤醒空闲 worker。 Stop accepting tasks and wake idle workers.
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

        /// join 所有已创建的 worker 线程。 Join all created worker threads.
        void join_workers() noexcept
        {
            for (std::thread& worker : workers) {
                if (worker.joinable()) {
                    worker.join();
                }
            }
        }

        /// 非阻塞校验并入队。 Non-blocking validation and enqueue.
        bool try_submit(execution::Job* job) noexcept
        {
            if (job == nullptr) {
                return false;
            }
            const execution::TaskDescriptor* task = job->task();
            if (task == nullptr || task->fn == nullptr) {
                return false;
            }
            // CPU Lane 只接受同步任务；异步任务须交给对应后端 Lane。 CPU Lane accepts only sync
            // tasks; async tasks must use matching backend Lane.
            if (task->mode != execution::ExecutionMode::Sync) {
                return false;
            }
            {
                std::lock_guard<std::mutex> lock(mutex);
                if (closing || in_flight >= concurrency || queue.full()) {
                    return false;
                }
                if (!queue.push_back(std::move(job))) {
                    return false;
                }
                ++in_flight;
            }
            cv_work.notify_one();
            return true;
        }

        /// 等待所有已接受任务完成。 Wait for all accepted tasks to complete.
        void drain()
        {
            std::unique_lock<std::mutex> lock(mutex);
            cv_done.wait(lock, [this] { return in_flight == 0 && notifying == 0; });
        }

        /// worker 循环：等待、执行上报并扣减在飞计数。 Worker loop: wait, execute/report, decrement
        /// in-flight.
        void worker_loop()
        {
            for (;;) {
                execution::Job* job = nullptr;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    cv_work.wait(lock, [this] { return closing || !queue.empty(); });
                    if (queue.empty()) {
                        if (closing) {
                            return;
                        }
                        continue;
                    }
                    if (!queue.pop_front(job)) {
                        continue;
                    }
                }

                const bool fired = job->completion().fire(execute_job(job));
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    if (in_flight > 0) {
                        --in_flight;
                    }
                    if (fired) {
                        ++notifying;
                    }
                    if (in_flight == 0 && notifying == 0) {
                        cv_done.notify_all();
                    }
                }
                if (fired) {
                    sink->notify(job);
                    {
                        std::lock_guard<std::mutex> lock(mutex);
                        if (notifying > 0) {
                            --notifying;
                        }
                        if (in_flight == 0 && notifying == 0) {
                            cv_done.notify_all();
                        }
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
            // 线程创建失败：关闭并 join 已启动线程，避免悬垂。 Thread creation failed: close and
            // join started threads to avoid dangling.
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

    bool CpuLane::try_submit(execution::Job* job) noexcept { return state_->try_submit(job); }

    void CpuLane::close() noexcept { state_->request_close(); }

    void CpuLane::drain() { state_->drain(); }

} // namespace fluxel::backend_cpu
