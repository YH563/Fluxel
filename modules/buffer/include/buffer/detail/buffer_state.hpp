// Fluxel buffer 模块内部状态定义；仅本模块 src/ 可见，不属于公开接口。
// Fluxel buffer module internal state definitions; visible only to this module's src/ and not
// part of the public interface.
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

    /**
     * @brief 单个槽位的运行期记录；地址在 SlotPool 生命周期内稳定。
     *        Runtime record of a single slot; its address is stable for the SlotPool's lifetime.
     */
    struct SlotRecord
    {
        SlotClassId class_id{}; ///< 所属 SlotClass 身份。 Owning SlotClass identity.
        SlotId id{};            ///< 槽位 index 与当前 generation。 Slot index and
                                ///< current generation.
        std::atomic<std::size_t> ref_count{0}; ///< 共享 Slot 句柄引用计数，池外不直接修改。
                                               ///< Shared Slot handle refcount; not modified
                                               ///< directly outside the pool.
        bool in_use = false; ///< 是否被池标记为占用；受 SlotPoolState::mutex 保护。 Whether the
                             ///< pool marks it in use; protected by SlotPoolState::mutex.
        memory::ByteSpan workspace; ///< 指向所属 class slab 内固定位置的内部存储区视图（字段名
                                    ///< 沿用 workspace）。 View of the fixed internal storage area
                                    ///< within the owning class slab (field name kept as
                                    ///< workspace).
        std::size_t alignment = 0; ///< 存储区对齐值；空布局为 0。 Storage alignment; 0 for empty
                                   ///< layout.
    };

    /**
     * @brief 一种同形状槽位的分配桶：一份 layout、独立 slab、空闲栈和等待队列。
     *        Allocation bucket for same-shape slots: one layout, an independent slab, a free stack,
     *        and a wait queue.
     */
    struct SlotClassState
    {
        memory::SlotLayout layout; ///< 该类槽位共享的固定布局。 Fixed layout shared by
                                   ///< slots in this class.
        std::size_t capacity = 0;  ///< 槽位容量。 Slot capacity.
        std::size_t in_use = 0;    ///< 当前占用数；受 SlotPoolState::mutex 保护。 Current
                                   ///< in-use count; protected by SlotPoolState::mutex.
        memory::MemoryReservation storage; ///< 整块 class slab 的所有权；空布局时无效。 Ownership
                                           ///< of the whole class slab; invalid for empty layout.
        std::unique_ptr<SlotRecord[]> slots; ///< 固定大小的槽位记录数组；下标即槽位 index。 Fixed-
                                             ///< size slot record array; index is the slot index.
        std::vector<std::size_t> free_indices; ///< 空闲槽位下标栈。 Stack of free slot indices.
        std::condition_variable cv; ///< 槽位归还后唤醒等待该类槽位的线程。 Wakes threads waiting
                                    ///< for slots in this class after a slot is returned.
    };

    /**
     * @brief SlotPool 的内部状态；mutex 保护所有 class 的占用状态、空闲栈与聚合统计。
     *        Internal state of SlotPool; mutex protects all classes' occupancy state, free stacks,
     *        and aggregate statistics.
     */
    struct SlotPoolState
    {
        memory::MemoryPool* pool = nullptr; ///< 共享的底层内存池分配器。 Shared underlying memory
                                            ///< pool allocator.
        std::vector<std::unique_ptr<SlotClassState>> classes; ///< 构造后不再变化，地址稳定。
                                                              ///< Immutable after construction;
                                                              ///< addresses are stable.
        mutable std::mutex mutex; ///< 保护槽位状态、空闲栈与统计的互斥量。 Mutex protecting slot
                                  ///< state, free stacks, and statistics.
        SlotPoolStats stats{}; ///< 所有 class 的聚合统计快照。 Aggregate statistics snapshot
                               ///< across all classes.
    };

} // namespace fluxel::buffer::detail
