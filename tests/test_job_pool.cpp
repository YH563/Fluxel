#include <gtest/gtest.h>

#include "execution/execution.hpp"

#include <chrono>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

namespace {

    using fluxel::common::Error;
    using namespace fluxel::memory;
    using namespace fluxel::buffer;
    using namespace fluxel::execution;

    TaskResult noop_task(Job&, void*) { return TaskResult::ok(); }

    const TaskDescriptor kNoopTask{&noop_task, nullptr, ExecutionMode::Sync};

    SlotLayout make_host_layout(std::size_t bytes, std::size_t alignment = 16)
    {
        return SlotLayout({BufferSpec{"data", bytes, alignment, MemoryLocation::Host}});
    }

    /** @brief 提供 host 内存池与单 class SlotPool 的测试环境。 */
    /// Test environment providing a host memory pool and a single-class SlotPool.
    struct PoolEnv
    {
        HostMemoryPool memory_pool; ///< 底层 host 内存池。
        // Underlying host memory pool.
        SlotLayout layout = make_host_layout(64); ///< 单 buffer host 布局。
        // Single-buffer host layout.
        SlotPool slot_pool{memory_pool, std::vector<SlotClassSpec>{SlotClassSpec{layout, 16}}};
        SlotClassId class_id = *slot_pool.find_class(layout); ///< 测试用 class。
        // Class used for testing.

        /** @brief 从测试 class 获取一个槽位。 */
        /// Acquires a slot from the test class.
        Slot acquire() { return slot_pool.try_acquire(class_id); }
    };

    TEST(JobPoolTest, EnforcesFixedCapacityAndAssignsMonotonicIds)
    {
        PoolEnv env;
        JobPool jobs(2);
        EXPECT_EQ(jobs.capacity(), 2U);
        EXPECT_EQ(jobs.in_use(), 0U);
        EXPECT_EQ(jobs.stats().capacity, 2U);

        const auto t0 = std::chrono::steady_clock::now();
        Job* first = nullptr;
        Job* second = nullptr;
        {
            std::vector<JobPortBinding> inputs{{0, env.acquire()}};
            std::vector<JobPortBinding> outputs{{0, env.acquire()}};
            first = jobs.try_acquire(JobKey{100}, &kNoopTask, 5, inputs, outputs, t0);
        }
        ASSERT_NE(first, nullptr);
        EXPECT_EQ(first->id(), JobId{1});
        EXPECT_TRUE(first->id().valid());
        EXPECT_EQ(first->key(), JobKey{100});
        EXPECT_EQ(first->task(), &kNoopTask);
        EXPECT_EQ(first->node_id(), 5U);
        EXPECT_EQ(first->state(), JobState::Ready);
        EXPECT_EQ(first->timing().created, t0);
        EXPECT_EQ(jobs.in_use(), 1U);

        {
            std::vector<JobPortBinding> inputs{{0, env.acquire()}};
            std::vector<JobPortBinding> outputs{{0, env.acquire()}};
            second = jobs.try_acquire(JobKey{101}, &kNoopTask, 5, inputs, outputs);
        }
        ASSERT_NE(second, nullptr);
        EXPECT_NE(first, second);
        EXPECT_EQ(second->id(), JobId{2});
        EXPECT_EQ(second->key(), JobKey{101});

        JobPoolStats stats = jobs.stats();
        EXPECT_EQ(stats.in_use, 2U);
        EXPECT_EQ(stats.peak_in_use, 2U);
        EXPECT_EQ(stats.total_acquires, 2U);
        EXPECT_EQ(stats.total_releases, 0U);
        EXPECT_EQ(stats.acquire_failures, 0U);

        // 池满时非阻塞返回 nullptr，并累计获取失败次数。
        // When the pool is full, non-blocking acquisition returns nullptr and increments the
        // acquire failure count.
        std::vector<JobPortBinding> inputs{{0, env.acquire()}};
        std::vector<JobPortBinding> outputs{{0, env.acquire()}};
        EXPECT_EQ(jobs.try_acquire(JobKey{102}, &kNoopTask, 5, inputs, outputs), nullptr);
        stats = jobs.stats();
        EXPECT_EQ(stats.acquire_failures, 1U);
        EXPECT_EQ(stats.in_use, 2U);
        EXPECT_EQ(stats.total_acquires, 2U);
    }

    TEST(JobPoolTest, ReusesAddressReleasesSlotsAndResetsState)
    {
        PoolEnv env;
        JobPool jobs(1);

        Job* job = nullptr;
        const JobPortBinding* input_storage = nullptr;
        const JobPortBinding* output_storage = nullptr;
        const auto t0 = std::chrono::steady_clock::now();
        const auto t1 = t0 + std::chrono::milliseconds(2);
        {
            std::vector<JobPortBinding> inputs{{0, env.acquire()}, {1, env.acquire()}};
            std::vector<JobPortBinding> outputs{{0, env.acquire()}};
            EXPECT_EQ(env.slot_pool.stats().in_use, 3U);

            job = jobs.try_acquire(JobKey{1}, &kNoopTask, 2, inputs, outputs, t0);
            ASSERT_NE(job, nullptr);
            input_storage = job->inputs().data();
            output_storage = job->outputs().data();
            EXPECT_EQ(job->inputs().size(), 2U);
        }
        // 局部绑定销毁后仅 Job 持有 3 个槽位引用。
        // After local bindings are destroyed, only the Job holds the 3 slot references.
        EXPECT_EQ(env.slot_pool.stats().in_use, 3U);

        job->mark_running(t0);
        job->mark_failed("boom", t0, t1);
        EXPECT_EQ(job->error(), "boom");
        jobs.release(job);

        EXPECT_EQ(jobs.in_use(), 0U);
        EXPECT_EQ(jobs.stats().total_releases, 1U);
        EXPECT_EQ(env.slot_pool.stats().in_use, 0U);
        // 归还后 Job 被清空，但对象地址仍属于池。
        // After release, the Job is cleared, but its object address still belongs to the pool.
        EXPECT_FALSE(job->id().valid());
        EXPECT_EQ(job->task(), nullptr);
        EXPECT_EQ(job->state(), JobState::Ready);
        EXPECT_TRUE(job->inputs().empty());
        EXPECT_TRUE(job->outputs().empty());
        EXPECT_TRUE(job->error().empty());
        EXPECT_FALSE(job->completion().fired());

        // 重复归还忽略。
        // Duplicate release is ignored.
        jobs.release(job);
        EXPECT_EQ(jobs.stats().total_releases, 1U);
        EXPECT_EQ(jobs.in_use(), 0U);

        // 复用同一地址、单调分配新 id、清空旧状态并保留容器容量。
        // Reuses the same address, assigns a new monotonic id, clears old state, and retains
        // container capacity.
        {
            std::vector<JobPortBinding> inputs{{0, env.acquire()}, {1, env.acquire()}};
            std::vector<JobPortBinding> outputs{{0, env.acquire()}};
            Job* again = jobs.try_acquire(JobKey{9}, &kNoopTask, 3, inputs, outputs, t1);
            ASSERT_EQ(again, job);
            EXPECT_EQ(again->id(), JobId{2});
            EXPECT_EQ(again->key(), JobKey{9});
            EXPECT_EQ(again->node_id(), 3U);
            EXPECT_EQ(again->state(), JobState::Ready);
            EXPECT_TRUE(again->error().empty());
            EXPECT_EQ(again->timing().created, t1);
            EXPECT_EQ(again->inputs().data(), input_storage);
            EXPECT_EQ(again->outputs().data(), output_storage);

            again->mark_running(t1);
            again->mark_completed(t1, t1);
            jobs.release(again);
        }
        EXPECT_EQ(env.slot_pool.stats().in_use, 0U);
    }

    TEST(JobPoolTest, RejectsZeroCapacity) { EXPECT_THROW(JobPool(0), Error); }

    TEST(JobPoolTest, ValidationFailureDoesNotConsumeSlotOrId)
    {
        PoolEnv env;
        JobPool jobs(1);
        Slot slot = env.acquire();
        std::vector<JobPortBinding> duplicate_outputs{{0, slot}, {1, slot}};
        EXPECT_THROW(jobs.try_acquire(JobKey{1}, &kNoopTask, 0, {}, duplicate_outputs), Error);
        EXPECT_THROW(jobs.try_acquire(JobKey{1}, nullptr, 0, {}, {}), Error);
        JobPoolStats stats = jobs.stats();
        EXPECT_EQ(stats.in_use, 0U);
        EXPECT_EQ(stats.total_acquires, 0U);
        EXPECT_EQ(stats.acquire_failures, 0U);
        EXPECT_EQ(env.slot_pool.stats().in_use, 1U);

        // 失败不消耗 JobId：下一次成功获取仍拿到 id 1。
        // Failure does not consume a JobId: the next successful acquire still gets id 1.
        std::vector<JobPortBinding> outputs{{0, slot}};
        const auto now = std::chrono::steady_clock::now();
        Job* job = jobs.try_acquire(JobKey{2}, &kNoopTask, 0, {}, outputs, now);
        ASSERT_NE(job, nullptr);
        EXPECT_EQ(job->id(), JobId{1});
        ASSERT_EQ(job->outputs().size(), 1U);
        EXPECT_EQ(job->outputs()[0].slot.id(), slot.id());

        job->mark_canceled("test cancel", now);
        jobs.release(job);
        stats = jobs.stats();
        EXPECT_EQ(stats.total_acquires, 1U);
        EXPECT_EQ(stats.total_releases, 1U);
        EXPECT_EQ(stats.acquire_failures, 0U);
    }

    TEST(JobPoolTest, IgnoresInvalidAndNonTerminalReleases)
    {
        PoolEnv env;
        JobPool jobs(1);
        std::vector<JobPortBinding> outputs{{0, env.acquire()}};
        Job* job = jobs.try_acquire(JobKey{1}, &kNoopTask, 0, {}, outputs);
        ASSERT_NE(job, nullptr);

        // Ready 非终态不可归还。
        // Ready is non-terminal and cannot be released.
        jobs.release(job);
        EXPECT_EQ(jobs.in_use(), 1U);
        EXPECT_TRUE(job->id().valid());
        EXPECT_EQ(job->state(), JobState::Ready);
        EXPECT_EQ(jobs.stats().total_releases, 0U);

        // nullptr 与非本池指针被忽略。
        // nullptr and pointers from other pools are ignored.
        jobs.release(nullptr);
        int foreign = 0;
        jobs.release(reinterpret_cast<Job*>(&foreign));
        EXPECT_EQ(jobs.in_use(), 1U);
        EXPECT_EQ(jobs.stats().total_releases, 0U);

        const auto now = std::chrono::steady_clock::now();
        job->mark_running(now);
        jobs.release(job); // Running 也非终态。
        // Running is also non-terminal.
        EXPECT_EQ(jobs.in_use(), 1U);
        job->mark_completed(now, now);
        jobs.release(job);
        EXPECT_EQ(jobs.in_use(), 0U);
        EXPECT_EQ(jobs.stats().total_releases, 1U);

        // 重复归还忽略。
        // Duplicate release is ignored.
        jobs.release(job);
        EXPECT_EQ(jobs.in_use(), 0U);
        EXPECT_EQ(jobs.stats().total_releases, 1U);
    }

} // namespace
