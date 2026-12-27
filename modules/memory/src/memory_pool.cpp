#include "memory/detail/memory_math.hpp"
#include "memory/detail/memory_state.hpp"
#include "memory/memory.hpp"

#include <algorithm>
#include <new>
#include <utility>

namespace fluxel::memory {

    // 基类构造时建立独立统计状态；派生类构造期间即可安全调用 stats/record_*。
    // The base constructor creates independent statistics state; derived constructors can safely
    // call stats/record_* during construction.
    MemoryPool::MemoryPool() : state_(std::make_unique<detail::MemoryPoolState>()) {}

    MemoryPool::~MemoryPool() = default;

    bool MemoryPool::supports(MemoryLocation location) const noexcept
    {
        // 基类只支持 Host；Pinned/Device 由后续后端覆盖。
        // The base class supports Host only; Pinned/Device are overridden by future backends.
        return location == MemoryLocation::Host;
    }

    MemoryPoolStats MemoryPool::stats() const noexcept
    {
        // 锁内复制快照，避免调用方观察到半更新状态。
        // Copy the snapshot under the lock so callers never observe a partially updated state.
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->stats;
    }

    MemoryReservation MemoryPool::reserve(std::size_t bytes, std::size_t alignment)
    {
        if (bytes == 0) {
            throw common::Error("MemoryPool::reserve: bytes must be > 0");
        }
        if (!detail::is_power_of_two(alignment)) {
            throw common::Error("MemoryPool::reserve: alignment must be a non-zero power of two");
        }

        // 先构造元数据，避免 allocate 成功后构造预留句柄失败导致内存泄漏。
        // Build metadata first so a failure to construct the reservation handle after allocate
        // succeeds does not leak memory.
        auto reservation_state = std::make_unique<detail::MemoryReservationState>();
        reservation_state->pool = this;
        reservation_state->size = bytes;
        reservation_state->alignment = alignment;

        void* ptr = allocate(bytes, alignment);
        if (ptr == nullptr) {
            throw common::Error("MemoryPool::reserve: allocate returned null");
        }
        reservation_state->data = ptr;
        // 从此处起内存所有权由 reservation 托管：即使后续步骤抛异常也会归还。
        // From here on, memory ownership is managed by reservation and returned even if later steps
        // throw.
        MemoryReservation reservation(std::move(reservation_state));

        // 成功分配后再更新统计，保证失败路径不污染计数。
        // Update statistics only after successful allocation so failure paths do not pollute
        // counters.
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            ++state_->stats.active_reservations;
            state_->stats.active_bytes += bytes;
            state_->stats.peak_active_bytes =
                std::max(state_->stats.peak_active_bytes, state_->stats.active_bytes);
            ++state_->stats.total_reservations;
        }

        return reservation;
    }

    void MemoryPool::release(void* ptr, std::size_t bytes, std::size_t alignment) noexcept
    {
        if (ptr == nullptr) {
            return;
        }
        // 先归还底层块，再扣减 active 统计；guard 避免异常重复释放导致下溢。
        // Return the underlying block first, then decrement active statistics; guards prevent
        // underflow from abnormal duplicate releases.
        deallocate(ptr, bytes, alignment);
        std::lock_guard<std::mutex> lock(state_->mutex);
        if (state_->stats.active_reservations > 0) {
            --state_->stats.active_reservations;
        }
        if (state_->stats.active_bytes >= bytes) {
            state_->stats.active_bytes -= bytes;
        }
    }

    void MemoryPool::record_backend_allocation() noexcept
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ++state_->stats.backend_allocations;
    }

    void MemoryPool::record_block_reuse() noexcept
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        ++state_->stats.reused_blocks;
    }

    HostMemoryPool::HostMemoryPool() : state_(std::make_unique<detail::HostMemoryPoolState>()) {}

    HostMemoryPool::~HostMemoryPool()
    {
        // 未归还的预留由调用方保证先释放；这里只清理缓存中的空闲块。
        // Callers guarantee outstanding reservations are released first; only cached free blocks
        // are cleaned up here.
        std::lock_guard<std::mutex> lock(state_->mutex);
        for (const auto& block : state_->free_blocks) {
            ::operator delete (block.ptr, std::align_val_t{block.alignment});
        }
    }

    void* HostMemoryPool::allocate(std::size_t bytes, std::size_t alignment)
    {
        // 优先复用同 (bytes, alignment) 的缓存块，避免重复系统分配。
        // Prefer reusing a cached block with the same (bytes, alignment) to avoid repeated system
        // allocations.
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            for (auto it = state_->free_blocks.begin(); it != state_->free_blocks.end(); ++it) {
                if (it->bytes == bytes && it->alignment == alignment) {
                    void* ptr = it->ptr;
                    state_->free_blocks.erase(it);
                    // 锁序固定为 HostMemoryPoolState::mutex -> MemoryPoolState::mutex。
                    // Lock order is fixed as HostMemoryPoolState::mutex -> MemoryPoolState::mutex.
                    record_block_reuse();
                    return ptr;
                }
            }
        }

        // 无可用缓存时走对齐 operator new，并记录新分配次数。
        // With no cached block available, use aligned operator new and record a new allocation.
        void* ptr = ::operator new (bytes, std::align_val_t{alignment});
        record_backend_allocation();
        return ptr;
    }

    void HostMemoryPool::deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept
    {
        if (ptr == nullptr) {
            return;
        }
        // 归还块进入缓存列表，推迟到后续同形状请求或池析构再真正释放。
        // The returned block enters the cache; actual release is deferred until a matching request
        // or pool destruction.
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->free_blocks.push_back(
            detail::HostMemoryPoolState::FreeBlock{ptr, bytes, alignment});
    }

} // namespace fluxel::memory
