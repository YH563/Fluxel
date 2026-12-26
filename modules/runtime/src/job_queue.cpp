#include <runtime/detail/runtime_state.hpp>
#include <runtime/runtime.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <utility>

namespace fluxel::runtime {

    namespace {

        // 在持有 state.mutex 且确认队列未关闭时按策略入队；Block 满位由调用方提前等待。
        PushOutcome enqueue_locked(detail::JobQueueState& state, JobSubmission&& submission,
                                   std::chrono::steady_clock::time_point now)
        {
            PushOutcome outcome;
            if (state.count == state.capacity) {
                switch (state.policy) {
                    case DropPolicy::DropNewest:
                        ++state.stats.dropped_newest;
                        return outcome;
                    case DropPolicy::DropOldest: {
                        // 淘汰队头最旧条目，通过 PushOutcome 交还调用方处理。
                        outcome.evicted = true;
                        outcome.evicted_submission = std::move(state.ring[state.head]);
                        state.head = (state.head + 1) % state.capacity;
                        --state.count;
                        ++state.stats.dropped_oldest;
                        break;
                    }
                    case DropPolicy::Block:
                        // 调用方应在等待到空位后再入队；防御性拒绝。
                        return outcome;
                }
            }

            // 入队时刻由队列打点，供队列等待统计与 Job.timing.enqueued 继承。
            submission.enqueued_at = now;
            state.ring[state.tail] = std::move(submission);
            state.tail = (state.tail + 1) % state.capacity;
            ++state.count;
            state.stats.depth = state.count;
            ++state.stats.total_pushes;
            state.stats.peak_depth = std::max(state.stats.peak_depth, state.count);
            outcome.accepted = true;
            return outcome;
        }

        // 在持有 state.mutex 且队列非空时弹出队头，并累计条目等待时间。
        void pop_locked(detail::JobQueueState& state, JobSubmission& out,
                        std::chrono::steady_clock::time_point now)
        {
            out = std::move(state.ring[state.head]);
            state.head = (state.head + 1) % state.capacity;
            --state.count;
            state.stats.depth = state.count;
            ++state.stats.total_pops;

            const auto wait = now - out.enqueued_at;
            const auto wait_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(wait).count();
            if (wait_ns > 0) {
                const auto value = static_cast<std::uint64_t>(wait_ns);
                state.stats.total_wait_ns += value;
                state.stats.max_wait_ns = std::max(state.stats.max_wait_ns, value);
            }
        }

    } // namespace

    BoundedJobQueue::BoundedJobQueue(std::size_t capacity, DropPolicy policy)
    {
        if (capacity == 0) {
            throw common::Error("BoundedJobQueue: capacity must be > 0");
        }
        if (capacity > std::numeric_limits<std::size_t>::max() / sizeof(JobSubmission)) {
            throw common::Error("BoundedJobQueue: capacity overflow");
        }
        state_ = std::make_unique<detail::JobQueueState>();
        state_->policy = policy;
        state_->capacity = capacity;
        state_->ring.resize(capacity);
        state_->stats.capacity = capacity;
    }

    BoundedJobQueue::~BoundedJobQueue() = default;

    PushOutcome BoundedJobQueue::push(JobSubmission&& submission)
    {
        detail::JobQueueState& state = *state_;
        PushOutcome outcome;
        bool notify_consumer = false;
        {
            std::unique_lock<std::mutex> lock(state.mutex);
            if (state.closed) {
                return outcome;
            }
            if (state.policy == DropPolicy::Block && state.count == state.capacity) {
                ++state.stats.blocked_pushes;
                state.not_full.wait(
                    lock, [&state] { return state.closed || state.count < state.capacity; });
                if (state.closed) {
                    return outcome;
                }
            }
            outcome =
                enqueue_locked(state, std::move(submission), std::chrono::steady_clock::now());
            notify_consumer = outcome.accepted;
        }
        if (notify_consumer) {
            state.not_empty.notify_one();
        }
        return outcome;
    }

    PushOutcome BoundedJobQueue::try_push(JobSubmission&& submission)
    {
        detail::JobQueueState& state = *state_;
        PushOutcome outcome;
        bool notify_consumer = false;
        {
            std::lock_guard<std::mutex> lock(state.mutex);
            if (state.closed) {
                return outcome;
            }
            if (state.policy == DropPolicy::Block && state.count == state.capacity) {
                return outcome;
            }
            outcome =
                enqueue_locked(state, std::move(submission), std::chrono::steady_clock::now());
            notify_consumer = outcome.accepted;
        }
        if (notify_consumer) {
            state.not_empty.notify_one();
        }
        return outcome;
    }

    PushOutcome BoundedJobQueue::push_for(JobSubmission&& submission,
                                          std::chrono::steady_clock::duration timeout)
    {
        detail::JobQueueState& state = *state_;
        PushOutcome outcome;
        bool notify_consumer = false;
        {
            std::unique_lock<std::mutex> lock(state.mutex);
            if (state.closed) {
                return outcome;
            }
            if (state.policy == DropPolicy::Block && state.count == state.capacity) {
                ++state.stats.blocked_pushes;
                const bool ready = state.not_full.wait_for(lock, timeout, [&state] {
                    return state.closed || state.count < state.capacity;
                });
                if (!ready || state.closed) {
                    return outcome;
                }
            }
            outcome =
                enqueue_locked(state, std::move(submission), std::chrono::steady_clock::now());
            notify_consumer = outcome.accepted;
        }
        if (notify_consumer) {
            state.not_empty.notify_one();
        }
        return outcome;
    }

    bool BoundedJobQueue::try_pop(JobSubmission& out) noexcept
    {
        detail::JobQueueState& state = *state_;
        bool popped = false;
        {
            std::lock_guard<std::mutex> lock(state.mutex);
            if (state.count == 0) {
                return false;
            }
            pop_locked(state, out, std::chrono::steady_clock::now());
            popped = true;
        }
        if (popped && state.policy == DropPolicy::Block) {
            state.not_full.notify_one();
        }
        return popped;
    }

    bool BoundedJobQueue::pop_for(JobSubmission& out, std::chrono::steady_clock::duration timeout)
    {
        detail::JobQueueState& state = *state_;
        JobSubmission temp;
        bool popped = false;
        {
            std::unique_lock<std::mutex> lock(state.mutex);
            const bool ready = state.not_empty.wait_for(
                lock, timeout, [&state] { return state.count > 0 || state.closed; });
            if (!ready || state.count == 0) {
                // 超时或已关闭且队列排空。
                return false;
            }
            pop_locked(state, temp, std::chrono::steady_clock::now());
            popped = true;
        }
        out = std::move(temp);
        if (popped && state.policy == DropPolicy::Block) {
            state.not_full.notify_one();
        }
        return true;
    }

    void BoundedJobQueue::close() noexcept
    {
        detail::JobQueueState& state = *state_;
        {
            std::lock_guard<std::mutex> lock(state.mutex);
            if (state.closed) {
                return;
            }
            state.closed = true;
        }
        // 解锁后唤醒所有阻塞中的生产者与消费者。
        state.not_empty.notify_all();
        state.not_full.notify_all();
    }

    JobQueueStats BoundedJobQueue::stats() const noexcept
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->stats;
    }

    std::size_t BoundedJobQueue::size() const noexcept
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->count;
    }

    std::size_t BoundedJobQueue::capacity() const noexcept { return state_->capacity; }

    bool BoundedJobQueue::closed() const noexcept
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->closed;
    }

} // namespace fluxel::runtime
