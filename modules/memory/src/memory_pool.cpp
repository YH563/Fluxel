#include "memory/detail/memory_math.hpp"
#include "memory/detail/memory_state.hpp"
#include "memory/memory.hpp"

#include <algorithm>
#include <new>
#include <utility>

namespace fluxel::memory {

    // 基类构造建立独立统计状态；派生类构造期间即可调用 stats/record_*。 Base ctor creates stats
    // state so derived ctors can call stats/record_*.
    MemoryPool::MemoryPool() : state_(std::make_unique<detail::MemoryPoolState>()) {}

    MemoryPool::~MemoryPool() = default;

    bool MemoryPool::supports(MemoryLocation location) const noexcept
    {
        // 基类仅支持 Host；Pinned/Device 留待后端实现。 Base supports Host only; Pinned/Device for
        // backends.
        return location == MemoryLocation::Host;
    }

    MemoryPoolStats MemoryPool::stats() const noexcept
    {
        // 锁内复制快照，避免观察到半更新状态。 Copy snapshot under lock to avoid partial updates.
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

        // 先构造元数据，避免 allocate 后构造句柄失败导致泄漏。 Build metadata first to avoid leak
        // if handle ctor fails.
        auto reservation_state = std::make_unique<detail::MemoryReservationState>();
        reservation_state->pool = this;
        reservation_state->size = bytes;
        reservation_state->alignment = alignment;

        void* ptr = allocate(bytes, alignment);
        if (ptr == nullptr) {
            throw common::Error("MemoryPool::reserve: allocate returned null");
        }
        reservation_state->data = ptr;
        // 此后所有权由 reservation 托管，后续抛异常也会归还。 Ownership moves to reservation;
        // memory is returned even if later steps throw.
        MemoryReservation reservation(std::move(reservation_state));

        // 成功分配后才更新统计，失败路径不污染计数。 Update stats only on success to keep failure
        // paths clean.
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
        // 先归还底层块，再扣减 active 统计；判零防止重复释放下溢。 Deallocate first, then decrement
        // active stats; guards prevent underflow.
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
        // 调用方保证预留先释放；这里只清理缓存空闲块。 Callers release reservations first; only
        // cached blocks are freed here.
        std::lock_guard<std::mutex> lock(state_->mutex);
        for (const auto& block : state_->free_blocks) {
            ::operator delete (block.ptr, std::align_val_t{block.alignment});
        }
    }

    void* HostMemoryPool::allocate(std::size_t bytes, std::size_t alignment)
    {
        // 优先复用同 (bytes, alignment) 的缓存块。 Prefer reusing a cached block of the same
        // (bytes, alignment).
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            for (auto it = state_->free_blocks.begin(); it != state_->free_blocks.end(); ++it) {
                if (it->bytes == bytes && it->alignment == alignment) {
                    void* ptr = it->ptr;
                    state_->free_blocks.erase(it);
                    // 锁序固定为 HostMemoryPoolState::mutex -> MemoryPoolState::mutex。 Lock order:
                    // HostMemoryPoolState::mutex -> MemoryPoolState::mutex.
                    record_block_reuse();
                    return ptr;
                }
            }
        }

        // 无可用缓存时走对齐 operator new 并记录新分配。 Fall back to aligned operator new and
        // record allocation.
        void* ptr = ::operator new (bytes, std::align_val_t{alignment});
        record_backend_allocation();
        return ptr;
    }

    void HostMemoryPool::deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept
    {
        if (ptr == nullptr) {
            return;
        }
        // 归还块进入缓存，延后到复用或析构时释放。 Cached and released later on reuse or
        // destruction.
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->free_blocks.push_back(
            detail::HostMemoryPoolState::FreeBlock{ptr, bytes, alignment});
    }

} // namespace fluxel::memory
