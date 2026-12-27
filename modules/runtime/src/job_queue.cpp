#include <runtime/detail/job_queue.hpp>

#include <chrono>
#include <memory>
#include <utility>

namespace fluxel::runtime {

    namespace {

        // 把 common 模板统计映射为 runtime 内部 JobQueueStats。
        JobQueueStats to_public_stats(const common::BoundedQueueStats& stats) noexcept
        {
            JobQueueStats result;
            result.capacity = stats.capacity;
            result.depth = stats.depth;
            result.peak_depth = stats.peak_depth;
            result.total_pushes = stats.total_pushes;
            result.total_pops = stats.total_pops;
            result.dropped_newest = stats.dropped_newest;
            result.dropped_oldest = stats.dropped_oldest;
            result.blocked_pushes = stats.blocked_pushes;
            result.total_wait_ns = stats.total_wait_ns;
            result.max_wait_ns = stats.max_wait_ns;
            return result;
        }

        // 把 common 模板入队结果映射为 runtime 内部 PushOutcome。
        PushOutcome to_public_outcome(common::BoundedQueuePushOutcome<JobSubmission>&& outcome)
        {
            PushOutcome result;
            result.accepted = outcome.accepted;
            result.evicted = outcome.evicted;
            if (outcome.evicted_item.has_value()) {
                result.evicted_submission = std::move(*outcome.evicted_item);
            }
            return result;
        }

    } // namespace

    BoundedJobQueue::BoundedJobQueue(std::size_t capacity, DropPolicy policy)
        : state_(std::make_unique<common::BoundedQueue<JobSubmission>>(capacity, policy))
    {
    }

    BoundedJobQueue::~BoundedJobQueue() = default;

    PushOutcome BoundedJobQueue::push(JobSubmission&& submission)
    {
        return to_public_outcome(state_->push(std::move(submission)));
    }

    PushOutcome BoundedJobQueue::try_push(JobSubmission&& submission)
    {
        return to_public_outcome(state_->try_push(std::move(submission)));
    }

    PushOutcome BoundedJobQueue::push_for(JobSubmission&& submission,
                                          std::chrono::steady_clock::duration timeout)
    {
        return to_public_outcome(state_->push_for(std::move(submission), timeout));
    }

    bool BoundedJobQueue::try_pop(JobSubmission& out) noexcept { return state_->try_pop(out); }

    bool BoundedJobQueue::pop_for(JobSubmission& out, std::chrono::steady_clock::duration timeout)
    {
        return state_->pop_for(out, timeout);
    }

    void BoundedJobQueue::close() noexcept { state_->close(); }

    JobQueueStats BoundedJobQueue::stats() const noexcept
    {
        return to_public_stats(state_->stats());
    }

    std::size_t BoundedJobQueue::size() const noexcept { return state_->size(); }

    std::size_t BoundedJobQueue::capacity() const noexcept { return state_->capacity(); }

    bool BoundedJobQueue::closed() const noexcept { return state_->closed(); }

} // namespace fluxel::runtime
