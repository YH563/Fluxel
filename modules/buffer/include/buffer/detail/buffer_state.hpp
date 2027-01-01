// Buffer 模块内部状态；仅本模块可见。 Internal state; module-private.
#pragma once

#include "buffer/buffer.hpp"

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

namespace fluxel::buffer::detail {

    /// 单槽位运行期记录；地址稳定。 Per-slot runtime record; stable address.
    struct SlotRecord
    {
        LayoutId layout_id{};
        SlotId id{};
        std::atomic<std::size_t> ref_count{0}; ///< 引用计数，池外不改。 Refcount; pool-only writes.
        bool in_use = false;      ///< 是否占用；受 mutex 保护。 In-use; mutex-protected.
        memory::ByteSpan storage; ///< 区域 slab 内固定存储视图。 Fixed view in region slab.
        std::size_t alignment = 0; ///< 对齐；空布局为 0。 Alignment; 0 for empty layout.
        common::DataKey key{};     ///< 绑定的数据 key。 Bound data key.
        bool key_bound = false; ///< key 是否已绑定；发布前单写者设置。 Key bound flag.
    };

    /// 同 layout 槽位区域：布局、slab、空闲栈与 cv。 Layout region: layout, slab, free stack, cv.
    struct LayoutRegionState
    {
        memory::Layout layout;    ///< 固定共享布局。 Fixed shared layout.
        std::size_t capacity = 0; ///< 槽位容量。 Slot capacity.
        std::size_t in_use = 0; ///< 当前占用数；受 mutex 保护。 In-use count; mutex-protected.
        memory::MemoryReservation storage; ///< slab 所有权（空布局无）。 Owns slab; none if empty.
        std::unique_ptr<SlotRecord[]> slots; ///< 记录数组，下标为 index。 Array indexed by index.
        std::vector<std::size_t> free_indices; ///< 空闲下标栈。 Free index stack.
        std::condition_variable cv; ///< 归还后唤醒等待者。 Wakes waiters on return.
    };

    /// SlotPool 内部状态；mutex 保护占用与统计。 Internal state; mutex guards occupancy and stats.
    struct SlotPoolState
    {
        memory::MemoryPool* pool = nullptr; ///< 共享内存池。 Shared memory pool.
        std::vector<std::unique_ptr<LayoutRegionState>> regions; ///< 构造后不变。 Immutable.
        mutable std::mutex mutex; ///< 保护状态与统计。 Guards state and stats.
        SlotPoolStats stats{};    ///< 聚合统计。 Aggregate stats.
    };

} // namespace fluxel::buffer::detail
