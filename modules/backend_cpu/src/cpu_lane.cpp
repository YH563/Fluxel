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

        // 执行单个 Job：调用内部任务入口、捕获异常、写入 Completion 并通知 sink。
        // Execute a single Job: call the internal task entry, catch exceptions, write the
        // Completion, and notify the sink.
        void execute_job(execution::Job* job, execution::CompletionSink& sink)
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

            if (job->completion().fire(std::move(result))) {
                sink.notify(job);
            }
        }

    } // namespace

    struct CpuLane::State
    {
        execution::LaneId id = 0;                  ///< Lane 标识。 Lane identifier.
        execution::CompletionSink* sink = nullptr; ///< 完成通知 sink，非拥有。
                                                   ///< Completion notification sink; non-owning.
        std::size_t concurrency = 0;               ///< worker 数 = 容量。
                                                   ///< Worker count = capacity.
        common::RingBuffer<execution::Job*> queue; ///< 固定容量任务队列。
                                                   ///< Fixed-capacity task queue.
        std::mutex mutex;                 ///< 保护队列、在飞计数与关闭标志。
                                          ///< Protects queue, in-flight count, closing flag.
        std::condition_variable cv_work;  ///< worker 等待任务/关闭。
                                          ///< Workers wait for tasks/shutdown.
        std::condition_variable cv_done;  ///< drain 等待在飞任务归零。
                                          ///< drain waits for in-flight tasks to reach zero.
        std::size_t in_flight = 0;        ///< 已接受但尚未完成通知的任务数。
                                          ///< Accepted tasks not yet reporting completion.
        bool closing = false;             ///< 是否已停止接收新任务。
                                          ///< Whether new tasks are no longer accepted.
        std::vector<std::thread> workers; ///< worker 线程集合。
                                          ///< Worker thread collection.

        State(execution::LaneId lane_id, std::size_t worker_count,
              execution::CompletionSink& completion_sink)
            : id(lane_id), sink(&completion_sink), concurrency(worker_count), queue(worker_count)
        {
        }

        State(const State&) = delete;
        State& operator=(const State&) = delete;

        /**
         * @brief 停止接收新任务并唤醒所有空闲 worker。
         *        Stop accepting new tasks and wake all idle workers.
         */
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

        /**
         * @brief join 所有已创建的 worker 线程。
         *        Join all created worker threads.
         */
        void join_workers() noexcept
        {
            for (std::thread& worker : workers) {
                if (worker.joinable()) {
                    worker.join();
                }
            }
        }

        /**
         * @brief 非阻塞提交校验与入队。
         *        Non-blocking submission validation and enqueue.
         */
        bool try_submit(execution::Job* job) noexcept
        {
            if (job == nullptr) {
                return false;
            }
            const execution::TaskDescriptor* task = job->task();
            if (task == nullptr || task->fn == nullptr) {
                return false;
            }
            // CPU Lane 只接受同步任务；异步提交任务必须交给对应后端 Lane。
            // The CPU Lane only accepts synchronous tasks; async-submit tasks must go to the
            // corresponding backend Lane.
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

        /**
         * @brief 等待所有已接受任务完成并通知 sink。
         *        Wait for all accepted tasks to complete and notify the sink.
         */
        void drain()
        {
            std::unique_lock<std::mutex> lock(mutex);
            cv_done.wait(lock, [this] { return in_flight == 0; });
        }

        /**
         * @brief worker 循环：等待任务 → 执行/上报 → 扣减在飞计数。
         *        Worker loop: wait for a task -> execute/report -> decrement in-flight count.
         */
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

                execute_job(job, *sink);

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
            // Some thread creation failed: stop and join already started threads to avoid
            // dangling references during destruction.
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
