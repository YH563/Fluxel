#include "memory/detail/memory_state.hpp"
#include "memory/memory.hpp"

#include <utility>

namespace fluxel::memory {

    MemoryReservation::MemoryReservation() noexcept = default;

    MemoryReservation::MemoryReservation(
        std::unique_ptr<detail::MemoryReservationState> state) noexcept
        : state_(std::move(state))
    {
    }

    MemoryReservation::~MemoryReservation() { reset(); }

    // 默认移动转移 unique_ptr 所有权，源句柄自动变为空。
    // Default move transfers unique_ptr ownership and leaves the source handle empty.
    MemoryReservation::MemoryReservation(MemoryReservation&& other) noexcept = default;

    MemoryReservation& MemoryReservation::operator=(MemoryReservation&& other) noexcept
    {
        if (this != &other) {
            // 覆盖前先归还当前持有的内存，再接管源状态。
            // Release currently held memory before overwriting, then take over the source state.
            reset();
            state_ = std::move(other.state_);
        }
        return *this;
    }

    bool MemoryReservation::valid() const noexcept { return state_ && state_->data != nullptr; }

    void* MemoryReservation::data() noexcept { return state_ ? state_->data : nullptr; }

    const void* MemoryReservation::data() const noexcept { return state_ ? state_->data : nullptr; }

    std::size_t MemoryReservation::size() const noexcept { return state_ ? state_->size : 0; }

    std::size_t MemoryReservation::alignment() const noexcept
    {
        return state_ ? state_->alignment : 0;
    }

    ByteSpan MemoryReservation::bytes() noexcept
    {
        return state_ ? ByteSpan(static_cast<std::byte*>(state_->data), state_->size) : ByteSpan();
    }

    ConstByteSpan MemoryReservation::bytes() const noexcept
    {
        return state_ ? ConstByteSpan(static_cast<const std::byte*>(state_->data), state_->size)
                      : ConstByteSpan();
    }

    void MemoryReservation::reset() noexcept
    {
        if (state_) {
            // 先归还底层内存，再销毁元数据；reset 后 valid() 为 false。
            // Return underlying memory first, then destroy metadata; valid() is false after reset.
            if (state_->pool != nullptr && state_->data != nullptr) {
                state_->pool->release(state_->data, state_->size, state_->alignment);
            }
            state_.reset();
        }
    }

} // namespace fluxel::memory
