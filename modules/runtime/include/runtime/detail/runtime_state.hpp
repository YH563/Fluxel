// Fluxel runtime 模块内部状态定义；仅本模块 src/ 可见，不属于公开接口。
#pragma once

#include <runtime/runtime.hpp>

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

namespace fluxel::runtime::detail {

    /** @brief 单个槽位的运行期记录；地址在 SlotPool 生命周期内稳定。 */
    struct SlotRecord
    {
        SlotClassId class_id{};                ///< 所属 SlotClass 身份。
        SlotId id{};                           ///< 槽位 index 与当前 generation。
        std::atomic<std::size_t> ref_count{0}; ///< 共享 Slot 句柄引用计数，池外不直接修改。
        bool in_use = false; ///< 是否被池标记为占用；受 SlotPoolState::mutex 保护。
        memory::ByteSpan workspace; ///< 指向所属 class slab 内固定位置的 workspace 视图。
        std::size_t alignment = 0; ///< workspace 对齐值；空布局为 0。
    };

    /** @brief 一种同形状槽位的分配桶：一份 layout、独立 slab、空闲栈和等待队列。 */
    struct SlotClassState
    {
        memory::SlotLayout layout;         ///< 该类槽位共享的固定布局。
        std::size_t capacity = 0;          ///< 槽位容量。
        std::size_t in_use = 0;            ///< 当前占用数；受 SlotPoolState::mutex 保护。
        memory::MemoryReservation storage; ///< 整块 class slab 的所有权；空布局时无效。
        std::unique_ptr<SlotRecord[]> slots; ///< 固定大小的槽位记录数组；下标即槽位 index。
        std::vector<std::size_t> free_indices; ///< 空闲槽位下标栈。
        std::condition_variable cv; ///< 槽位归还后唤醒等待该类槽位的线程。
    };

    /** @brief SlotPool 的内部状态；mutex 保护所有 class 的占用状态、空闲栈与聚合统计。 */
    struct SlotPoolState
    {
        memory::MemoryPool* pool = nullptr; ///< 共享的底层内存池分配器。
        std::vector<std::unique_ptr<SlotClassState>> classes; ///< 构造后不再变化，地址稳定。
        mutable std::mutex mutex; ///< 保护槽位状态、空闲栈与统计的互斥量。
        SlotPoolStats stats{};    ///< 所有 class 的聚合统计快照。
    };

    /** @brief BoundedJobQueue 的内部状态；mutex 保护环形缓冲、容量、关闭标志与统计。 */
    struct JobQueueState
    {
        DropPolicy policy = DropPolicy::Block; ///< 溢出策略；构造后不变。
        std::size_t capacity = 0;              ///< 容量上限；构造后不变。
        std::vector<JobSubmission> ring;   ///< 固定容量环形缓冲，构造期一次分配。
        std::size_t head = 0;              ///< 队头下标。
        std::size_t tail = 0;              ///< 队尾下标（下一个写入位置）。
        std::size_t count = 0;             ///< 当前深度。
        bool closed = false;               ///< 是否已关闭。
        mutable std::mutex mutex;          ///< 保护以上队列状态与统计。
        std::condition_variable not_empty; ///< 消费者等待队列非空。
        std::condition_variable not_full;  ///< Block 生产者等待队列有空位。
        JobQueueStats stats{};             ///< 统计快照。
    };

} // namespace fluxel::runtime::detail
