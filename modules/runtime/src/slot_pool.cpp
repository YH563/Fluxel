#include <runtime/detail/runtime_state.hpp>
#include <runtime/runtime.hpp>

#include <algorithm>
#include <limits>
#include <mutex>
#include <utility>

namespace fluxel::runtime {

    namespace {

        // 计算单个槽位在 slab 内的跨度；向上对齐到布局最大对齐，空布局跨度为 0。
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

    } // namespace

    SlotPool::SlotPool(memory::MemoryPool& pool, memory::SlotLayout layout, std::size_t capacity)
    {
        if (capacity == 0) {
            throw common::Error("SlotPool: capacity must be > 0");
        }

        // 先创建 state_ 并完成元数据赋值；后续任一异常都会自动清理已构造的状态与预留。
        state_ = std::make_unique<detail::SlotPoolState>();
        state_->pool = &pool;
        state_->layout = std::move(layout);
        state_->capacity = capacity;
        state_->stats.capacity = capacity;

        // 构造期校验内存池能力，避免热路径才发现 location 不支持。
        for (const memory::BufferSpec& spec : state_->layout.buffers()) {
            if (!state_->pool->supports(spec.location)) {
                throw common::Error("SlotPool: MemoryPool does not support buffer '" + spec.name +
                                    "' location");
            }
        }

        const std::size_t required_bytes = state_->layout.required_bytes();
        const std::size_t stride =
            aligned_slot_stride(required_bytes, state_->layout.max_alignment());
        if (stride != 0 && capacity > std::numeric_limits<std::size_t>::max() / stride) {
            throw common::Error("SlotPool: total workspace size overflow");
        }

        // 空布局不申请 slab；非空布局一次性预留 capacity * stride 的连续内存。
        if (required_bytes != 0) {
            state_->storage =
                state_->pool->reserve(stride * capacity, state_->layout.max_alignment());
        }

        // 每个槽位 workspace 在构造期一次划分好，acquire/release 只改占用状态。
        state_->slots.resize(capacity);
        if (required_bytes != 0) {
            auto* base = static_cast<std::byte*>(state_->storage.data());
            for (std::size_t i = 0; i < capacity; ++i) {
                state_->slots[i].workspace = memory::ByteSpan(base + i * stride, required_bytes);
            }
        }

        state_->free_indices.reserve(capacity);
        // 逆序压栈，使首次 acquire 优先拿到 index 0。
        for (std::size_t i = capacity; i-- > 0;) {
            state_->free_indices.push_back(i);
        }
    }

    SlotPool::~SlotPool() = default;

    Slot SlotPool::try_acquire()
    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        return try_acquire_locked();
    }

    Slot SlotPool::try_acquire_for(std::chrono::steady_clock::duration timeout)
    {
        std::unique_lock<std::mutex> lock(state_->mutex);
        // 谓词为 true 时持锁返回；超时则本次获取计为失败。
        if (!state_->cv.wait_for(lock, timeout, [this] { return !state_->free_indices.empty(); })) {
            ++state_->stats.acquire_failures;
            return {};
        }
        return try_acquire_locked();
    }

    Slot SlotPool::try_acquire_locked()
    {
        // 前置条件：调用方已持有 state_->mutex；空闲栈为空时立即返回空句柄。
        if (state_->free_indices.empty()) {
            ++state_->stats.acquire_failures;
            return {};
        }

        const std::size_t index = state_->free_indices.back();
        state_->free_indices.pop_back();
        detail::SlotRecord& record = state_->slots[index];
        record.in_use = true;
        // 槽位身份在锁内确定；Slot 只携带不可变快照，归还时再校验 generation。
        const SlotId id{index, record.generation};

        ++state_->stats.total_acquires;
        state_->stats.in_use = state_->capacity - state_->free_indices.size();
        state_->stats.peak_in_use = std::max(state_->stats.peak_in_use, state_->stats.in_use);

        // 空布局没有实际 workspace，alignment 固定为 0。
        const std::size_t alignment =
            state_->layout.required_bytes() == 0 ? 0 : state_->layout.max_alignment();
        return Slot(this, id, record.workspace, alignment);
    }

    void SlotPool::release_slot(SlotId id) noexcept
    {
        bool released = false;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            // 校验下标、占用状态与 generation，忽略重复或过期归还。
            if (id.index >= state_->slots.size()) {
                return;
            }
            detail::SlotRecord& record = state_->slots[id.index];
            if (!record.in_use || record.generation != id.generation) {
                return;
            }

            record.in_use = false;
            ++record.generation;
            if (record.generation == 0) { // 跳过保留的无效值 0。
                record.generation = 1;
            }
            state_->free_indices.push_back(id.index);

            ++state_->stats.total_releases;
            state_->stats.in_use = state_->capacity - state_->free_indices.size();
            released = true;
        }
        // 解锁后再唤醒，避免被唤醒线程立即阻塞在互斥量上。
        if (released) {
            state_->cv.notify_one();
        }
    }

    SlotPoolStats SlotPool::stats() const noexcept
    {
        // 统计在锁内整体拷贝，调用方不会读到半更新快照。
        std::lock_guard<std::mutex> lock(state_->mutex);
        return state_->stats;
    }

    // capacity/layout/pool 在构造完成后不再变化，读取无需加锁。
    std::size_t SlotPool::capacity() const noexcept { return state_->capacity; }

    const memory::SlotLayout& SlotPool::layout() const noexcept { return state_->layout; }

    memory::MemoryPool& SlotPool::pool() const noexcept { return *state_->pool; }

} // namespace fluxel::runtime
