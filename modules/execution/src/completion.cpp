#include "execution/execution.hpp"

#include <utility>

namespace fluxel::execution {

    Completion::Completion() noexcept = default;

    bool Completion::fire(CompletionResult result) noexcept
    {
        // 先抢占 Writing 所有权，确保并发重复 fire 不会同时写结果。
        // First claim Writing ownership so concurrent duplicate fire calls cannot write the
        // result at the same time.
        std::uint8_t expected = state_pending;
        if (!state_.compare_exchange_strong(expected, state_writing, std::memory_order_acq_rel,
                                            std::memory_order_relaxed)) {
            return false;
        }
        // 先写结果，再 release 发布 fired 状态；读者 acquire 读取后结果可见。
        // Write the result first, then publish the fired state with release; readers that load
        // it with acquire can see the result.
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
        // 复位仅由调度器在回收时调用；清空错误文本但保留其容量。
        // reset() is only called by the scheduler during reclamation; clear the error text but
        // retain its capacity.
        result_.status = CompletionStatus::Failed;
        result_.error.clear();
        result_.started = {};
        result_.completed = {};
        state_.store(state_pending, std::memory_order_release);
    }

} // namespace fluxel::execution
