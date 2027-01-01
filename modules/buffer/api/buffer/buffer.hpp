// Buffer 模块槽位接口；不经 api/ 公开。 Internal slot/slot-pool interface.
#pragma once

#include "common/common.hpp"
#include "memory/memory.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace fluxel::buffer {

    /// 槽位身份；generation 防旧句柄误用。 Slot identity; generation blocks stale handles.
    struct SlotId
    {
        std::size_t index = 0; ///< 区域内固定下标。 Fixed index within region.
        std::uint64_t generation = 0; ///< 代际（从 1 起，0 为空）。 Generation (from 1; 0 empty).

        bool operator==(const SlotId&) const noexcept = default;
    };

    /// 内存布局区域身份；默认无效。 Layout region id; default invalid.
    struct LayoutId
    {
        static constexpr std::size_t invalid_value = static_cast<std::size_t>(-1);

        std::size_t value = invalid_value; ///< 注册顺序下标。 Registration order index.

        bool valid() const noexcept { return value != invalid_value; }

        bool operator==(const LayoutId&) const noexcept = default;
    };

    /// 注册一个 layout 区域：单块布局与槽位容量。 Layout region spec: layout and capacity.
    struct LayoutRegionSpec
    {
        memory::Layout layout;    ///< 槽位共享布局。 Shared slot layout.
        std::size_t capacity = 0; ///< 槽位数量，必须 > 0。 Slot capacity; must be > 0.
    };

    /// SlotPool 线程安全统计快照。 Thread-safe SlotPool stats snapshot.
    struct SlotPoolStats
    {
        std::size_t layout_count = 0;     ///< 已注册 layout 数。 Registered layout count.
        std::size_t capacity = 0;         ///< 槽位总容量。 Total slot capacity.
        std::size_t in_use = 0;           ///< 当前占用槽位数。 Currently used slots.
        std::size_t peak_in_use = 0;      ///< in_use 历史峰值。 Peak in_use.
        std::uint64_t total_acquires = 0; ///< 累计 acquire 次数。 Total acquires.
        std::uint64_t total_releases = 0; ///< 累计 release 次数。 Total releases.
        std::uint64_t acquire_failures = 0; ///< 容量耗尽/超时失败。 Capacity/timeout failures.
    };

    namespace detail {
        struct SlotRecord;
        struct SlotPoolState;
    } // namespace detail

    class SlotPool;

    /// 共享引用槽位句柄；最后引用释放时归还槽位。 Shared slot handle; returned on last release.
    /// 须待使用者完成后释放，异步经 Completion。 Release after users done; async via Completion.
    class Slot
    {
    public:
        /// 构造空句柄。 Construct an empty handle.
        Slot() noexcept;
        /// 释放引用；最后一个引用归还槽位。 Releases ref; last ref returns the slot.
        ~Slot();

        /// 拷贝共享同一槽位并递增引用计数。 Copy shares the slot and increments refcount.
        Slot(const Slot& other) noexcept;
        /// 先释放当前引用，再共享 other。 Releases current ref, then shares other.
        Slot& operator=(const Slot& other) noexcept;
        /// 转移引用，不改变引用计数。 Transfers ref without changing refcount.
        Slot(Slot&& other) noexcept;
        /// 先释放当前引用，再接管 other。 Releases current ref, then takes over other.
        Slot& operator=(Slot&& other) noexcept;

        /// 是否持有引用；空布局槽位仍为 true。 Whether a ref is held; true for empty-layout slots.
        bool valid() const noexcept;
        /// 槽位身份；空句柄返回 {0, 0}。 Slot identity; {0, 0} if empty.
        SlotId id() const noexcept;
        /// 所属 layout 区域；空句柄返回无效值。 Owning layout id; invalid if empty.
        LayoutId layout_id() const noexcept;
        /// 所属 layout；空句柄抛错。 Owning layout; throws if empty.
        const memory::Layout& layout() const;

        /// 存储区首地址；空时返回 nullptr。 Storage base pointer; nullptr if empty.
        void* data() noexcept;
        /// 只读存储区首地址；空时返回 nullptr。 Const storage base pointer; nullptr if empty.
        const void* data() const noexcept;
        /// 可写字节视图；空时返回空视图。 Writable byte view; empty view if empty.
        memory::ByteSpan bytes() noexcept;
        /// 只读字节视图；空时返回空视图。 Read-only byte view; empty view if empty.
        memory::ConstByteSpan bytes() const noexcept;
        /// 存储区字节数；空时返回 0。 Storage size in bytes; 0 if empty.
        std::size_t size() const noexcept;
        /// 存储区对齐；空时返回 0。 Storage alignment; 0 if empty.
        std::size_t alignment() const noexcept;

        /// 是否已绑定 key。 Whether a key is bound.
        bool has_key() const noexcept;
        /// 绑定的 DataKey；未绑定或空句柄返回默认值。 Bound DataKey; default if unbound/empty.
        common::DataKey key() const noexcept;
        /// 绑定 key；空句柄或重复绑定抛错。 Binds key; throws if empty or already bound.
        void bind_key(common::DataKey key);

        /// 释放引用；幂等，空句柄无操作。 Releases ref; idempotent and no-op if empty.
        void release() noexcept;

    private:
        friend class SlotPool;
        /// 由 SlotPool 构造单引用句柄。 Constructs a single-reference handle for SlotPool.
        Slot(SlotPool* pool, detail::SlotRecord* record) noexcept;

        SlotPool* pool_ = nullptr;
        detail::SlotRecord* record_ = nullptr;
    };

    /// 按 layout 分区域的槽位池；共享 MemoryPool，热路径不分配。 Layout-region slot pool;
    /// shared MemoryPool, no hot-path alloc.
    class SlotPool
    {
    public:
        /// 注册 layout 区域并预留 slab；失败抛错无残留。 Registers layout regions/slabs; throws.
        SlotPool(memory::MemoryPool& pool, std::vector<LayoutRegionSpec> regions);
        /// 释放所有 slab；要求 Slot 已先销毁。 Releases slabs; Slots must be destroyed first.
        ~SlotPool();

        /// 禁止拷贝：池持有独立 slab 与同步状态。 Non-copyable: owns slabs and sync state.
        SlotPool(const SlotPool&) = delete;
        SlotPool& operator=(const SlotPool&) = delete;
        /// 禁止移动：Slot 持有指向本对象的指针。 Non-movable: Slots point to this object.
        SlotPool(SlotPool&&) = delete;
        SlotPool& operator=(SlotPool&&) = delete;

        /// 非阻塞获取；非法 id 抛错，耗尽返回空句柄。 Non-blocking acquire; invalid id throws.
        Slot try_acquire(LayoutId layout_id);
        /// 等待空位（<=0 立即）；超时返回空句柄。 Waits (<=0 immediate); timeout returns empty.
        Slot try_acquire_for(LayoutId layout_id, std::chrono::steady_clock::duration timeout);

        /// 聚合统计快照。 Aggregated statistics snapshot.
        SlotPoolStats stats() const noexcept;
        std::size_t layout_count() const noexcept;
        /// 按 layout 查找区域；未找到返回 nullopt。 Finds region by layout; nullopt if missing.
        std::optional<LayoutId> find_layout(const memory::Layout& layout) const noexcept;
        /// 指定区域布局；非法 id 抛错。 Region layout; throws on invalid id.
        const memory::Layout& layout(LayoutId layout_id) const;
        /// 指定区域容量；非法 id 抛错。 Region capacity; throws on invalid id.
        std::size_t capacity(LayoutId layout_id) const;
        /// 共享底层 MemoryPool。 Shared underlying MemoryPool.
        memory::MemoryPool& pool() const noexcept;

    private:
        friend class Slot;
        /// 最后引用释放后校验身份并归还槽位。 Validates identity; returns slot on last release.
        void release_slot(LayoutId layout_id, SlotId id) noexcept;
        // 调用方须持有 state_->mutex 且已校验 layout_id。 Caller holds mutex and validated
        // layout_id.
        Slot try_acquire_locked(LayoutId layout_id);

        std::unique_ptr<detail::SlotPoolState> state_;
    };

} // namespace fluxel::buffer
