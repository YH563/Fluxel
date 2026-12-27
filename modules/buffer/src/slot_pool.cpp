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

        // 计算单个槽位在 class slab 内的跨度；向上对齐到布局最大对齐，空布局跨度为 0。
        // Compute the stride of a single slot within the class slab; round up to the layout's
        // maximum alignment; stride is 0 for an empty layout.
        std::size_t aligned_slot_stride(std::size_t required_bytes, std::size_t alignment)
        {
            if (required_bytes == 0) {
                return 0;
            }
            if (required_bytes > std::numeric_limits<std::size_t>::max() - (alignment - 1)) {
                throw common::Error("SlotPool: slot workspace size overflow");
            }
            return (required_bytes + alignment - 1) & ~(alignment - 1);
        }

        // 比较两个布局的完整内容，用于拒绝重复 SlotClass 以及按布局查找 class。
        // Compare two layouts in full to reject duplicate SlotClasses and find classes by layout.
        bool same_layout(const memory::SlotLayout& lhs, const memory::SlotLayout& rhs)
        {
            if (lhs.required_bytes() != rhs.required_bytes() ||
                lhs.max_alignment() != rhs.max_alignment()) {
                return false;
            }
            const std::span<const memory::BufferSpec> lhs_buffers = lhs.buffers();
            const std::span<const memory::BufferSpec> rhs_buffers = rhs.buffers();
            if (lhs_buffers.size() != rhs_buffers.size()) {
                return false;
            }
            for (std::size_t i = 0; i < lhs_buffers.size(); ++i) {
                const memory::BufferSpec& a = lhs_buffers[i];
                const memory::BufferSpec& b = rhs_buffers[i];
                if (a.name != b.name || a.bytes != b.bytes || a.alignment != b.alignment ||
                    a.location != b.location) {
                    return false;
                }
            }
            return true;
        }

        bool valid_class_id(const detail::SlotPoolState& state, SlotClassId class_id) noexcept
        {
            return class_id.valid() && class_id.value < state.classes.size();
        }

    } // namespace

    SlotPool::SlotPool(memory::MemoryPool& pool, std::vector<SlotClassSpec> classes)
    {
        if (classes.empty()) {
            throw common::Error("SlotPool: at least one SlotClass is required");
        }

        std::size_t total_capacity = 0;
        for (std::size_t i = 0; i < classes.size(); ++i) {
            const SlotClassSpec& spec = classes[i];
            if (spec.capacity == 0) {
                throw common::Error("SlotPool: SlotClass capacity must be > 0");
            }
            if (spec.capacity > std::numeric_limits<std::size_t>::max() - total_capacity) {
                throw common::Error("SlotPool: total slot capacity overflow");
            }
            total_capacity += spec.capacity;

            for (std::size_t j = 0; j < i; ++j) {
                if (same_layout(spec.layout, classes[j].layout)) {
                    throw common::Error("SlotPool: duplicate SlotClass layout");
                }
            }
            // 构造期校验每个 class 的内存池能力，避免热路径才发现 location 不支持。
            // Validate the memory pool's capabilities for each class at construction to avoid
            // discovering unsupported locations on the hot path.
            for (const memory::BufferSpec& buffer : spec.layout.buffers()) {
                if (!pool.supports(buffer.location)) {
                    throw common::Error("SlotPool: MemoryPool does not support buffer '" +
                                        buffer.name + "' location");
                }
            }
        }

        // 先创建 state_ 并完成元数据赋值；后续任一异常都会自动清理已构造的 class 与 slab。
        // Create state_ and assign metadata first; any later exception automatically cleans up
        // constructed classes and slabs.
        state_ = std::make_unique<detail::SlotPoolState>();
        state_->pool = &pool;
        state_->classes.reserve(classes.size());
        state_->stats.class_count = classes.size();
        state_->stats.capacity = total_capacity;

        for (std::size_t class_index = 0; class_index < classes.size(); ++class_index) {
            SlotClassSpec& spec = classes[class_index];
            auto slot_class = std::make_unique<detail::SlotClassState>();
            slot_class->layout = std::move(spec.layout);
            slot_class->capacity = spec.capacity;

            const std::size_t required_bytes = slot_class->layout.required_bytes();
            const std::size_t alignment = slot_class->layout.max_alignment();
            const std::size_t stride = aligned_slot_stride(required_bytes, alignment);
            if (stride != 0 &&
                slot_class->capacity > std::numeric_limits<std::size_t>::max() / stride) {
                throw common::Error("SlotPool: total workspace size overflow");
            }

            // 每个 class 持有独立的 MemoryReservation slab，但都来自同一个共享 MemoryPool。
            // 空布局 class 不申请 slab，仍按容量管理槽位占用。
            // Each class holds an independent MemoryReservation slab from the same shared
            // MemoryPool. Empty-layout classes reserve no slab but still manage slot occupancy by
            // capacity.
            if (required_bytes != 0) {
                slot_class->storage = pool.reserve(stride * slot_class->capacity, alignment);
            }

            slot_class->slots = std::make_unique<detail::SlotRecord[]>(slot_class->capacity);
            auto* base =
                required_bytes != 0 ? static_cast<std::byte*>(slot_class->storage.data()) : nullptr;
            const SlotClassId class_id{class_index};
            for (std::size_t i = 0; i < slot_class->capacity; ++i) {
                detail::SlotRecord& record = slot_class->slots[i];
                record.class_id = class_id;
                record.id = SlotId{i, 1};
                record.workspace = required_bytes != 0
                                       ? memory::ByteSpan(base + i * stride, required_bytes)
                                       : memory::ByteSpan{};
                record.alignment = required_bytes != 0 ? alignment : 0;
            }

            slot_class->free_indices.reserve(slot_class->capacity);
            // 逆序压栈，使该 class 首次 acquire 优先拿到 index 0。
            // Push in reverse order so the first acquire of the class gets index 0.
            for (std::size_t i = slot_class->capacity; i-- > 0;) {
                slot_class->free_indices.push_back(i);
            }
            state_->classes.push_back(std::move(slot_class));
        }
    }

    SlotPool::~SlotPool() = default;

    Slot SlotPool::try_acquire(SlotClassId class_id)
    {
        if (!valid_class_id(*state_, class_id)) {
            throw common::Error("SlotPool::try_acquire: invalid SlotClassId");
        }
        std::lock_guard<std::mutex> lock(state_->mutex);
        return try_acquire_locked(class_id);
    }

    Slot SlotPool::try_acquire_for(SlotClassId class_id,
                                   std::chrono::steady_clock::duration timeout)
    {
        if (!valid_class_id(*state_, class_id)) {
            throw common::Error("SlotPool::try_acquire_for: invalid SlotClassId");
        }
        detail::SlotClassState& slot_class = *state_->classes[class_id.value];
        std::unique_lock<std::mutex> lock(state_->mutex);
        // 谓词为 true 时持锁返回；超时则本次获取计为失败。
        // Return holding the lock when the predicate is true; a timeout counts this acquire as a
        // failure.
        if (!slot_class.cv.wait_for(lock, timeout,
                                    [&slot_class] { return !slot_class.free_indices.empty(); })) {
            ++state_->stats.acquire_failures;
            return {};
        }
        return try_acquire_locked(class_id);
    }

    Slot SlotPool::try_acquire_locked(SlotClassId class_id)
    {
        // 前置条件：调用方已持有 state_->mutex 且 class_id 已校验；空闲栈为空时立即返回空句柄。
        // Precondition: caller holds state_->mutex and class_id has been validated; return an
        // empty handle immediately when the free stack is empty.
        detail::SlotClassState& slot_class = *state_->classes[class_id.value];
        if (slot_class.free_indices.empty()) {
            ++state_->stats.acquire_failures;
            return {};
        }

        const std::size_t index = slot_class.free_indices.back();
        slot_class.free_indices.pop_back();
        detail::SlotRecord& record = slot_class.slots[index];
        record.in_use = true;
        // 槽位身份在锁内确定；Slot 共享引用快照，归还时再校验 class/index/generation。
        // Slot identity is determined under the lock; Slot shares a snapshot of the reference and
        // class/index/generation are revalidated on release.
        record.ref_count.store(1, std::memory_order_relaxed);

        ++slot_class.in_use;
        ++state_->stats.total_acquires;
        ++state_->stats.in_use;
        state_->stats.peak_in_use = std::max(state_->stats.peak_in_use, state_->stats.in_use);
        return Slot(this, &record);
    }

    void SlotPool::release_slot(SlotClassId class_id, SlotId id) noexcept
    {
        detail::SlotClassState* slot_class = nullptr;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            if (!valid_class_id(*state_, class_id)) {
                return;
            }
            slot_class = state_->classes[class_id.value].get();
            // 校验下标、占用状态与 generation，忽略重复或过期归还。
            // Validate index, in-use state, and generation; ignore duplicate or stale releases.
            if (id.index >= slot_class->capacity) {
                return;
            }
            detail::SlotRecord& record = slot_class->slots[id.index];
            if (!record.in_use || !(record.id == id)) {
                return;
            }

            record.in_use = false;
            ++record.id.generation;
            // 跳过保留的无效值 0。 Skip the reserved invalid value 0.
            if (record.id.generation == 0) {
                record.id.generation = 1;
            }
            slot_class->free_indices.push_back(id.index);

            if (slot_class->in_use > 0) {
                --slot_class->in_use;
            }
            ++state_->stats.total_releases;
            if (state_->stats.in_use > 0) {
                --state_->stats.in_use;
            }
        }
        // 解锁后再唤醒，避免被唤醒线程立即阻塞在互斥量上；每个 class 使用独立条件变量。
        // Notify after unlocking so woken threads do not immediately block on the mutex; each class
        // uses its own condition variable.
        if (slot_class != nullptr) {
            slot_class->cv.notify_one();
        }
    }

    SlotPoolStats SlotPool::stats() const noexcept
    {
        // 统计在锁内整体拷贝，调用方不会读到半更新快照。
        // Copy statistics as a whole under the lock so callers never read a partially updated
        // snapshot.
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->stats;
    }

    std::size_t SlotPool::class_count() const noexcept { return state_->classes.size(); }

    std::optional<SlotClassId> SlotPool::find_class(const memory::SlotLayout& layout) const noexcept
    {
        // class 构造后不再变化，因此读取无需加锁。
        // Classes do not change after construction, so reading requires no lock.
        for (std::size_t i = 0; i < state_->classes.size(); ++i) {
            if (same_layout(state_->classes[i]->layout, layout)) {
                return SlotClassId{i};
            }
        }
        return std::nullopt;
    }

    const memory::SlotLayout& SlotPool::layout(SlotClassId class_id) const
    {
        if (!valid_class_id(*state_, class_id)) {
            throw common::Error("SlotPool::layout: invalid SlotClassId");
        }
        return state_->classes[class_id.value]->layout;
    }

    std::size_t SlotPool::capacity(SlotClassId class_id) const
    {
        if (!valid_class_id(*state_, class_id)) {
            throw common::Error("SlotPool::capacity: invalid SlotClassId");
        }
        return state_->classes[class_id.value]->capacity;
    }

    memory::MemoryPool& SlotPool::pool() const noexcept { return *state_->pool; }

} // namespace fluxel::buffer
