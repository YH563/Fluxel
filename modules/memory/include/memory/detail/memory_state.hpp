// Fluxel memory 内部状态；仅供本模块 src/ 可见。 Fluxel memory internal state; visible only to this
// module's src/.
#pragma once

#include "memory/memory.hpp"

#include <cstddef>
#include <mutex>
#include <vector>

namespace fluxel::memory::detail {

    /// MemoryReservation 内部状态；state 存在即持有内存。 Internal reservation state; present state
    /// means memory is held.
    struct MemoryReservationState
    {
        /// 创建它的池，生命周期长于本状态。 Creating pool; outlives this state.
        MemoryPool* pool = nullptr;
        void* data = nullptr;
        std::size_t size = 0;
        std::size_t alignment = 0;
    };

    /// MemoryPool 共享统计状态；由 mutex 保护。 Shared pool stats state; protected by mutex.
    struct MemoryPoolState
    {
        mutable std::mutex mutex;
        MemoryPoolStats stats{};
    };

    /// HostMemoryPool 空闲块缓存状态。 Free-block cache state of HostMemoryPool.
    struct HostMemoryPoolState
    {
        /// 可复用空闲块；按 (bytes, alignment) 精确匹配。 Reusable free block; matched exactly by
        /// (bytes, alignment).
        struct FreeBlock
        {
            void* ptr = nullptr;
            std::size_t bytes = 0;
            std::size_t alignment = 0;
        };

        std::mutex mutex;
        std::vector<FreeBlock> free_blocks;
    };

} // namespace fluxel::memory::detail
