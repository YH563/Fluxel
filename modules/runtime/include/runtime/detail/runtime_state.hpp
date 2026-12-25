// Fluxel runtime 模块内部状态定义；仅本模块 src/ 可见，不属于公开接口。
#pragma once

#include <runtime/runtime.hpp>

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <vector>

namespace fluxel::runtime::detail {

    /** @brief 单个槽位的运行期记录；slots 数组下标即槽位 index。 */
    struct SlotRecord
    {
        std::uint64_t generation = 1; ///< 从 1 开始；0 保留为无效 generation。
        bool in_use = false;          ///< 当前是否已被 Slot 句柄占用。
        memory::ByteSpan workspace;   ///< 指向 slab 内固定位置的 workspace 视图。
    };

    /** @brief SlotPool 的内部状态；mutex 保护 slots/free_indices/stats 的并发访问。 */
    struct SlotPoolState
    {
        memory::MemoryPool* pool = nullptr; ///< 底层内存池，生命周期长于本状态。
        memory::SlotLayout layout;          ///< 单个槽位的固定布局。
        memory::MemoryReservation storage; ///< 整块槽位 slab 的所有权；空布局时无效。
        std::size_t capacity = 0;          ///< 槽位容量。
        std::vector<SlotRecord> slots;     ///< 固定大小的槽位记录数组。
        std::vector<std::size_t> free_indices; ///< 空闲槽位下标栈。
        mutable std::mutex mutex;   ///< 保护槽位状态、空闲栈与统计的互斥量。
        std::condition_variable cv; ///< 槽位归还后唤醒等待获取的线程。
        SlotPoolStats stats{};      ///< 当前统计快照。
    };

} // namespace fluxel::runtime::detail
