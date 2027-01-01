#include "buffer/buffer.hpp"
#include "buffer/detail/buffer_state.hpp"

#include <algorithm>
#include <atomic>
#include <limits>
#include <mutex>
#include <span>
#include <utility>

namespace fluxel::buffer {

    namespace {

        bool is_power_of_two(std::size_t value) noexcept
        {
            return value != 0 && (value & (value - 1)) == 0;
        }

        // 单槽位跨度向上对齐；空布局为 0。 Slot stride rounded to alignment; 0 if empty.
        std::size_t aligned_slot_stride(std::size_t bytes, std::size_t alignment)
        {
            if (bytes == 0) {
                return 0;
            }
            if (bytes > std::numeric_limits<std::size_t>::max() - (alignment - 1)) {
                throw common::Error("SlotPool: slot size overflow");
            }
            return (bytes + alignment - 1) & ~(alignment - 1);
        }

        bool valid_layout_id(const detail::SlotPoolState& state, LayoutId layout_id) noexcept
        {
            return layout_id.valid() && layout_id.value < state.regions.size();
        }

    } // namespace

    SlotPool::SlotPool(memory::MemoryPool& pool, std::vector<LayoutRegionSpec> regions)
    {
        if (regions.empty()) {
            throw common::Error("SlotPool: at least one layout region is required");
        }

        std::size_t total_capacity = 0;
        for (std::size_t i = 0; i < regions.size(); ++i) {
            const LayoutRegionSpec& spec = regions[i];
            if (spec.capacity == 0) {
                throw common::Error("SlotPool: region capacity must be > 0");
            }
            if (!is_power_of_two(spec.layout.alignment)) {
                throw common::Error("SlotPool: layout alignment must be a non-zero power of two");
            }
            if (spec.capacity > std::numeric_limits<std::size_t>::max() - total_capacity) {
                throw common::Error("SlotPool: total slot capacity overflow");
            }
            total_capacity += spec.capacity;

            for (std::size_t j = 0; j < i; ++j) {
                if (spec.layout == regions[j].layout) {
                    throw common::Error("SlotPool: duplicate layout region");
                }
            }
            if (!pool.supports(spec.layout.location)) {
                throw common::Error("SlotPool: MemoryPool does not support layout location");
            }
        }

        state_ = std::make_unique<detail::SlotPoolState>();
        state_->pool = &pool;
        state_->regions.reserve(regions.size());
        state_->stats.layout_count = regions.size();
        state_->stats.capacity = total_capacity;

        for (std::size_t region_index = 0; region_index < regions.size(); ++region_index) {
            LayoutRegionSpec& spec = regions[region_index];
            auto region = std::make_unique<detail::LayoutRegionState>();
            region->layout = spec.layout;
            region->capacity = spec.capacity;

            const std::size_t bytes = region->layout.bytes;
            const std::size_t alignment = region->layout.alignment;
            const std::size_t stride = aligned_slot_stride(bytes, alignment);
            if (stride != 0 &&
                region->capacity > std::numeric_limits<std::size_t>::max() / stride) {
                throw common::Error("SlotPool: total region storage size overflow");
            }

            // 每 layout 独立 slab；空布局不预留。 Per-layout slab; empty layout reserves none.
            if (bytes != 0) {
                region->storage = pool.reserve(stride * region->capacity, alignment);
            }

            region->slots = std::make_unique<detail::SlotRecord[]>(region->capacity);
            auto* base = bytes != 0 ? static_cast<std::byte*>(region->storage.data()) : nullptr;
            const LayoutId layout_id{region_index};
            for (std::size_t i = 0; i < region->capacity; ++i) {
                detail::SlotRecord& record = region->slots[i];
                record.layout_id = layout_id;
                record.id = SlotId{i, 1};
                record.storage =
                    bytes != 0 ? memory::ByteSpan(base + i * stride, bytes) : memory::ByteSpan{};
                record.alignment = bytes != 0 ? alignment : 0;
            }

            region->free_indices.reserve(region->capacity);
            // 逆序压栈，首次 acquire 取 index 0。 Push reversed so first acquire gets index 0.
            for (std::size_t i = region->capacity; i-- > 0;) {
                region->free_indices.push_back(i);
            }
            state_->regions.push_back(std::move(region));
        }
    }

    SlotPool::~SlotPool() = default;

    Slot SlotPool::try_acquire(LayoutId layout_id)
    {
        if (!valid_layout_id(*state_, layout_id)) {
            throw common::Error("SlotPool::try_acquire: invalid LayoutId");
        }
        std::lock_guard<std::mutex> lock(state_->mutex);
        return try_acquire_locked(layout_id);
    }

    Slot SlotPool::try_acquire_for(LayoutId layout_id, std::chrono::steady_clock::duration timeout)
    {
        if (!valid_layout_id(*state_, layout_id)) {
            throw common::Error("SlotPool::try_acquire_for: invalid LayoutId");
        }
        detail::LayoutRegionState& region = *state_->regions[layout_id.value];
        std::unique_lock<std::mutex> lock(state_->mutex);
        // 谓词为真持锁返回；超时计失败。 Predicate true returns locked; timeout counts failure.
        if (!region.cv.wait_for(lock, timeout,
                                [&region] { return !region.free_indices.empty(); })) {
            ++state_->stats.acquire_failures;
            return {};
        }
        return try_acquire_locked(layout_id);
    }

    Slot SlotPool::try_acquire_locked(LayoutId layout_id)
    {
        // 持有 state_->mutex 且 layout_id 已校验。 Holds state_->mutex; layout_id validated.
        detail::LayoutRegionState& region = *state_->regions[layout_id.value];
        if (region.free_indices.empty()) {
            ++state_->stats.acquire_failures;
            return {};
        }

        const std::size_t index = region.free_indices.back();
        region.free_indices.pop_back();
        detail::SlotRecord& record = region.slots[index];
        record.in_use = true;
        record.key = common::DataKey{};
        record.key_bound = false;
        // 身份在锁内确定，归还时再校验。 Identity fixed under lock; revalidated on release.
        record.ref_count.store(1, std::memory_order_relaxed);

        ++region.in_use;
        ++state_->stats.total_acquires;
        ++state_->stats.in_use;
        state_->stats.peak_in_use = std::max(state_->stats.peak_in_use, state_->stats.in_use);
        return Slot(this, &record);
    }

    void SlotPool::release_slot(LayoutId layout_id, SlotId id) noexcept
    {
        detail::LayoutRegionState* region = nullptr;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            if (!valid_layout_id(*state_, layout_id)) {
                return;
            }
            region = state_->regions[layout_id.value].get();
            // 校验 index/占用/gen，忽略重复或过期。 Validate index/use/gen; ignore duplicate/stale.
            if (id.index >= region->capacity) {
                return;
            }
            detail::SlotRecord& record = region->slots[id.index];
            if (!record.in_use || !(record.id == id)) {
                return;
            }

            record.in_use = false;
            record.key = common::DataKey{};
            record.key_bound = false;
            ++record.id.generation;
            // 跳过保留的无效值 0。 Skip the reserved invalid value 0.
            if (record.id.generation == 0) {
                record.id.generation = 1;
            }
            region->free_indices.push_back(id.index);

            if (region->in_use > 0) {
                --region->in_use;
            }
            ++state_->stats.total_releases;
            if (state_->stats.in_use > 0) {
                --state_->stats.in_use;
            }
        }
        // 解锁后唤醒，避免立即阻塞互斥量。 Notify after unlock to avoid immediate mutex block.
        if (region != nullptr) {
            region->cv.notify_one();
        }
    }

    SlotPoolStats SlotPool::stats() const noexcept
    {
        // 锁内整体拷贝，避免半更新快照。 Copy stats under lock to avoid partial snapshot.
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->stats;
    }

    std::size_t SlotPool::layout_count() const noexcept { return state_->regions.size(); }

    std::optional<LayoutId> SlotPool::find_layout(const memory::Layout& layout) const noexcept
    {
        // 区域构造后不变，读取无需加锁。 Regions immutable after construction; no lock needed.
        for (std::size_t i = 0; i < state_->regions.size(); ++i) {
            if (state_->regions[i]->layout == layout) {
                return LayoutId{i};
            }
        }
        return std::nullopt;
    }

    const memory::Layout& SlotPool::layout(LayoutId layout_id) const
    {
        if (!valid_layout_id(*state_, layout_id)) {
            throw common::Error("SlotPool::layout: invalid LayoutId");
        }
        return state_->regions[layout_id.value]->layout;
    }

    std::size_t SlotPool::capacity(LayoutId layout_id) const
    {
        if (!valid_layout_id(*state_, layout_id)) {
            throw common::Error("SlotPool::capacity: invalid LayoutId");
        }
        return state_->regions[layout_id.value]->capacity;
    }

    memory::MemoryPool& SlotPool::pool() const noexcept { return *state_->pool; }

} // namespace fluxel::buffer
