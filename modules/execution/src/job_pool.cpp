#include "execution/execution.hpp"

#include "common/common.hpp"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <memory>
#include <utility>

namespace fluxel::execution {

    JobPool::JobPool(std::size_t capacity)
    {
        if (capacity == 0) {
            throw common::Error("JobPool: capacity must be > 0");
        }
        if (capacity > std::numeric_limits<std::size_t>::max() / sizeof(Job)) {
            throw common::Error("JobPool: capacity overflow");
        }
        // 固定数组一次分配；地址在池生命周期内稳定，Job 默认构造为空闲形态。
        // Allocate the fixed array once; addresses stay stable for the pool lifetime and Jobs
        // are default-constructed in the idle form.
        slots_.reset(new Job[capacity]);
        free_indices_.reserve(capacity);
        // 逆序压栈，使首次 acquire 优先拿到下标 0。
        // Push in reverse order so the first acquire gets index 0 first.
        for (std::size_t i = capacity; i-- > 0;) {
            free_indices_.push_back(i);
        }
        stats_.capacity = capacity;
    }

    JobPool::~JobPool() = default;

    Job* JobPool::try_acquire(JobKey key, const TaskDescriptor* task, std::uint64_t node_id,
                              std::span<const JobPortBinding> inputs,
                              std::span<const JobPortBinding> outputs,
                              std::chrono::steady_clock::time_point created_at)
    {
        if (free_indices_.empty()) {
            ++stats_.acquire_failures;
            return nullptr;
        }
        // JobId 0 保留为无效值；空间耗尽时拒绝分配，不消耗空闲槽位。
        // JobId 0 is reserved as invalid; reject allocation when exhausted without consuming a
        // free slot.
        if (next_job_id_ == JobId::invalid_value) {
            throw common::Error("JobPool: JobId space exhausted");
        }

        const std::size_t index = free_indices_.back();
        Job& job = slots_[index];
        try {
            job.reset(JobId{next_job_id_}, key, task, node_id, inputs, outputs, created_at);
        } catch (...) {
            // 校验或分配失败：清理可能半写入的绑定，不弹出空闲槽位也不消耗 JobId。
            // Validation or allocation failed: clear possibly half-written bindings without
            // popping a free slot or consuming a JobId.
            job.clear();
            throw;
        }

        free_indices_.pop_back();
        ++next_job_id_;
        ++stats_.in_use;
        stats_.peak_in_use = std::max(stats_.peak_in_use, stats_.in_use);
        ++stats_.total_acquires;
        return &job;
    }

    void JobPool::release(Job* job) noexcept
    {
        if (job == nullptr) {
            return;
        }
        // 用地址范围确认指针来自本池固定数组，避免非法指针被误处理。
        // Use the address range to confirm the pointer comes from this pool's fixed array and
        // avoid mishandling invalid pointers.
        const auto base_addr = reinterpret_cast<std::uintptr_t>(slots_.get());
        const auto addr = reinterpret_cast<std::uintptr_t>(job);
        const std::size_t total_bytes = stats_.capacity * sizeof(Job);
        if (addr < base_addr || addr >= base_addr + total_bytes ||
            (addr - base_addr) % sizeof(Job) != 0) {
            return;
        }
        // 只归还已借出（id 有效）且已进入终态的 Job；重复/非法归还忽略。
        // Only release Jobs that were acquired (valid id) and are terminal; ignore
        // duplicate/invalid releases.
        if (!job->id().valid() || !is_terminal(job->state())) {
            return;
        }

        const std::size_t index = (addr - base_addr) / sizeof(Job);
        job->clear();
        free_indices_.push_back(index);
        if (stats_.in_use > 0) {
            --stats_.in_use;
        }
        ++stats_.total_releases;
    }

    JobPoolStats JobPool::stats() const noexcept { return stats_; }

    std::size_t JobPool::capacity() const noexcept { return stats_.capacity; }

    std::size_t JobPool::in_use() const noexcept { return stats_.in_use; }

} // namespace fluxel::execution
