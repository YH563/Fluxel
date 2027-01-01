#include "execution/execution.hpp"

#include <utility>

namespace fluxel::execution {

    Completion::Completion() noexcept = default;

    bool Completion::fire(CompletionResult result) noexcept
    {
        // 抢占 Writing，防并发重复 fire 写结果。 Claim Writing first; duplicate fires can't write.
        std::uint8_t expected = state_pending;
        if (!state_.compare_exchange_strong(expected, state_writing, std::memory_order_acq_rel,
                                            std::memory_order_relaxed)) {
            return false;
        }
        // 先写结果再 release 发布，acquire 可见。 Write result, release-publish; acquire sees it.
        result_ = std::move(result);
        state_.store(state_fired, std::memory_order_release);
        return true;
    }

    bool Completion::fired() const noexcept
    {
        return state_.load(std::memory_order_acquire) == state_fired;
    }

    const CompletionResult& Completion::result() const noexcept { return result_; }

    void Completion::reset() noexcept
    {
        // 仅调度器回收时调用，保留错误容量。 Scheduler-reclaim only; keeps error capacity.
        result_.status = CompletionStatus::Failed;
        result_.error.clear();
        result_.started = {};
        result_.completed = {};
        state_.store(state_pending, std::memory_order_release);
    }

} // namespace fluxel::execution
