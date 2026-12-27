#include <gtest/gtest.h>

#include <execution/execution.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

namespace {

    using fluxel::common::Error;
    using namespace fluxel::memory;
    using namespace fluxel::buffer;
    using namespace fluxel::execution;

    SlotLayout make_host_layout(std::size_t bytes, std::size_t alignment = 16)
    {
        return SlotLayout({BufferSpec{"data", bytes, alignment, MemoryLocation::Host}});
    }

    /** @brief 提供 host 内存池与单 class SlotPool 的测试环境。 */
    struct PoolEnv
    {
        HostMemoryPool memory_pool;               ///< 底层 host 内存池。
        SlotLayout layout = make_host_layout(64); ///< 单 buffer host 布局。
        SlotPool slot_pool{memory_pool, std::vector<SlotClassSpec>{SlotClassSpec{layout, 16}}};
        SlotClassId class_id = *slot_pool.find_class(layout); ///< 测试用 class。

        /** @brief 从测试 class 获取一个槽位。 */
        Slot acquire() { return slot_pool.try_acquire(class_id); }
    };

    JobSubmission make_submission(PoolEnv& env, std::uint64_t key)
    {
        return JobSubmission{JobKey{key}, 1, env.acquire(), {}};
    }

    TEST(JobQueueTest, RejectsZeroCapacity)
    {
        EXPECT_THROW(BoundedJobQueue(0, DropPolicy::Block), Error);
        EXPECT_THROW(BoundedJobQueue(0, DropPolicy::DropNewest), Error);
        EXPECT_THROW(BoundedJobQueue(0, DropPolicy::DropOldest), Error);
    }

    TEST(JobQueueTest, PreservesFifoOrderAndStats)
    {
        PoolEnv env;
        BoundedJobQueue queue(3, DropPolicy::DropNewest);
        EXPECT_EQ(queue.capacity(), 3U);
        EXPECT_EQ(queue.size(), 0U);
        EXPECT_FALSE(queue.closed());

        EXPECT_TRUE(queue.push(make_submission(env, 10)).accepted);
        EXPECT_TRUE(queue.try_push(make_submission(env, 11)).accepted);
        EXPECT_TRUE(
            queue.push_for(make_submission(env, 12), std::chrono::milliseconds(1)).accepted);

        JobQueueStats stats = queue.stats();
        EXPECT_EQ(stats.capacity, 3U);
        EXPECT_EQ(stats.depth, 3U);
        EXPECT_EQ(stats.peak_depth, 3U);
        EXPECT_EQ(stats.total_pushes, 3U);
        EXPECT_EQ(stats.total_pops, 0U);
        EXPECT_EQ(queue.size(), 3U);

        for (std::uint64_t expected = 10; expected <= 12; ++expected) {
            JobSubmission out;
            ASSERT_TRUE(queue.try_pop(out));
            EXPECT_EQ(out.key, JobKey{expected});
            EXPECT_EQ(out.node_id, 1U);
            EXPECT_NE(out.enqueued_at, std::chrono::steady_clock::time_point{});
        }
        JobSubmission out;
        EXPECT_FALSE(queue.try_pop(out));

        stats = queue.stats();
        EXPECT_EQ(stats.depth, 0U);
        EXPECT_EQ(stats.peak_depth, 3U);
        EXPECT_EQ(stats.total_pops, 3U);
        EXPECT_LE(stats.max_wait_ns, stats.total_wait_ns);
        EXPECT_EQ(env.slot_pool.stats().in_use, 0U);
    }

    TEST(JobQueueTest, DropNewestRejectsAndKeepsIncomingIntact)
    {
        PoolEnv env;
        BoundedJobQueue queue(2, DropPolicy::DropNewest);
        EXPECT_TRUE(queue.push(make_submission(env, 1)).accepted);
        EXPECT_TRUE(queue.push(make_submission(env, 2)).accepted);

        JobSubmission third = make_submission(env, 3);
        const SlotId third_id = third.input.id();
        PushOutcome outcome = queue.push(std::move(third));
        EXPECT_FALSE(outcome.accepted);
        EXPECT_FALSE(outcome.evicted);
        // 被拒绝时入参不被移走，Slot 仍归调用方。
        EXPECT_TRUE(third.input.valid());
        EXPECT_EQ(third.input.id(), third_id);
        EXPECT_EQ(env.slot_pool.stats().in_use, 3U);

        JobQueueStats stats = queue.stats();
        EXPECT_EQ(stats.dropped_newest, 1U);
        EXPECT_EQ(stats.dropped_oldest, 0U);
        EXPECT_EQ(stats.total_pushes, 2U);
        EXPECT_EQ(stats.depth, 2U);

        JobSubmission out;
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out.key, JobKey{1});
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out.key, JobKey{2});
        EXPECT_FALSE(queue.try_pop(out));
    }

    TEST(JobQueueTest, DropOldestEvictsOldestAndAcceptsIncoming)
    {
        PoolEnv env;
        BoundedJobQueue queue(2, DropPolicy::DropOldest);
        PushOutcome first = queue.push(make_submission(env, 1));
        EXPECT_TRUE(first.accepted);
        EXPECT_FALSE(first.evicted);
        EXPECT_TRUE(queue.push(make_submission(env, 2)).accepted);

        JobSubmission third = make_submission(env, 3);
        const SlotId third_id = third.input.id();
        PushOutcome outcome = queue.push(std::move(third));
        EXPECT_TRUE(outcome.accepted);
        EXPECT_TRUE(outcome.evicted);
        EXPECT_EQ(outcome.evicted_submission.key, JobKey{1});
        EXPECT_TRUE(outcome.evicted_submission.input.valid());
        // 被接受的入参已被移走。
        EXPECT_FALSE(third.input.valid());

        JobQueueStats stats = queue.stats();
        EXPECT_EQ(stats.dropped_oldest, 1U);
        EXPECT_EQ(stats.dropped_newest, 0U);
        EXPECT_EQ(stats.total_pushes, 3U);
        EXPECT_EQ(stats.depth, 2U);
        EXPECT_EQ(stats.peak_depth, 2U);

        JobSubmission out;
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out.key, JobKey{2});
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out.key, JobKey{3});
        EXPECT_EQ(out.input.id(), third_id);
        EXPECT_FALSE(queue.try_pop(out));
    }

    TEST(JobQueueTest, BlockTryPushDoesNotWaitAndPushForTimesOut)
    {
        PoolEnv env;
        BoundedJobQueue queue(1, DropPolicy::Block);
        EXPECT_TRUE(queue.push(make_submission(env, 1)).accepted);

        JobSubmission second = make_submission(env, 2);
        PushOutcome nonblocking = queue.try_push(std::move(second));
        EXPECT_FALSE(nonblocking.accepted);
        EXPECT_TRUE(second.input.valid());
        EXPECT_EQ(queue.stats().blocked_pushes, 0U);

        PushOutcome timed = queue.push_for(std::move(second), std::chrono::milliseconds(5));
        EXPECT_FALSE(timed.accepted);
        EXPECT_TRUE(second.input.valid());
        EXPECT_EQ(queue.stats().blocked_pushes, 1U);
        EXPECT_EQ(queue.stats().dropped_newest, 0U);
        EXPECT_EQ(queue.stats().dropped_oldest, 0U);

        JobSubmission out;
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out.key, JobKey{1});

        PushOutcome accepted = queue.push_for(std::move(second), std::chrono::milliseconds(5));
        EXPECT_TRUE(accepted.accepted);
        EXPECT_FALSE(second.input.valid());
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out.key, JobKey{2});
    }

    TEST(JobQueueTest, BlockingProducerIsWokenByPop)
    {
        PoolEnv env;
        BoundedJobQueue queue(1, DropPolicy::Block);
        ASSERT_TRUE(queue.push(make_submission(env, 1)).accepted);

        JobSubmission second = make_submission(env, 2);
        PushOutcome thread_outcome;
        std::atomic<bool> started{false};
        std::thread producer([&queue, &second, &thread_outcome, &started] {
            started.store(true);
            thread_outcome = queue.push(std::move(second));
        });
        while (!started.load()) {
            std::this_thread::yield();
        }
        for (int i = 0; i < 1000 && queue.stats().blocked_pushes == 0; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_EQ(queue.stats().blocked_pushes, 1U);

        JobSubmission out;
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out.key, JobKey{1});
        producer.join();
        EXPECT_TRUE(thread_outcome.accepted);
        EXPECT_FALSE(second.input.valid());

        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out.key, JobKey{2});
    }

    TEST(JobQueueTest, CloseWakesBlockedProducerAndAllowsDraining)
    {
        PoolEnv env;
        BoundedJobQueue queue(1, DropPolicy::Block);
        ASSERT_TRUE(queue.push(make_submission(env, 1)).accepted);

        JobSubmission second = make_submission(env, 2);
        PushOutcome thread_outcome;
        std::atomic<bool> started{false};
        std::thread producer([&queue, &second, &thread_outcome, &started] {
            started.store(true);
            thread_outcome = queue.push(std::move(second));
        });
        while (!started.load()) {
            std::this_thread::yield();
        }
        for (int i = 0; i < 1000 && queue.stats().blocked_pushes == 0; ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_EQ(queue.stats().blocked_pushes, 1U);

        queue.close();
        EXPECT_TRUE(queue.closed());
        producer.join();
        EXPECT_FALSE(thread_outcome.accepted);
        EXPECT_TRUE(second.input.valid());

        // 关闭后拒绝新入队，且不移动入参。
        EXPECT_FALSE(queue.try_push(std::move(second)).accepted);
        EXPECT_TRUE(second.input.valid());

        // 已入队条目仍可排空，排空后 try_pop/pop_for 返回空。
        JobSubmission out;
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out.key, JobKey{1});
        EXPECT_FALSE(queue.try_pop(out));

        JobSubmission temp;
        EXPECT_FALSE(queue.pop_for(temp, std::chrono::milliseconds(5)));

        queue.close(); // 幂等。
        EXPECT_TRUE(queue.closed());
    }

    TEST(JobQueueTest, PopsWaitingSubmission)
    {
        PoolEnv env;
        BoundedJobQueue queue(2, DropPolicy::DropNewest);
        JobSubmission out;
        EXPECT_FALSE(queue.pop_for(out, std::chrono::milliseconds(1)));
        ASSERT_TRUE(queue.push(make_submission(env, 7)).accepted);
        ASSERT_TRUE(queue.pop_for(out, std::chrono::milliseconds(10)));
        EXPECT_EQ(out.key, JobKey{7});
    }

    TEST(JobQueueTest, SubmissionOwnsSlotReferences)
    {
        PoolEnv env;
        SlotId pushed_id;
        {
            BoundedJobQueue queue(2, DropPolicy::DropNewest);
            {
                JobSubmission sub = make_submission(env, 1);
                pushed_id = sub.input.id();
                EXPECT_TRUE(queue.push(std::move(sub)).accepted);
                EXPECT_FALSE(sub.input.valid());
            }
            EXPECT_EQ(env.slot_pool.stats().in_use, 1U);
            // 队列析构释放仍未出队条目持有的槽位引用。
        }
        EXPECT_EQ(env.slot_pool.stats().in_use, 0U);
        (void)pushed_id;

        BoundedJobQueue queue(1, DropPolicy::DropOldest);
        EXPECT_TRUE(queue.push(make_submission(env, 2)).accepted);
        EXPECT_EQ(env.slot_pool.stats().in_use, 1U);

        JobSubmission third = make_submission(env, 3);
        EXPECT_EQ(env.slot_pool.stats().in_use, 2U);
        PushOutcome outcome = queue.push(std::move(third));
        ASSERT_TRUE(outcome.accepted);
        ASSERT_TRUE(outcome.evicted);
        // 被淘汰条目仍持有旧槽位引用；清空它立即释放（2 → 1）。
        outcome.evicted_submission = JobSubmission{};
        EXPECT_EQ(env.slot_pool.stats().in_use, 1U);

        JobSubmission popped;
        ASSERT_TRUE(queue.try_pop(popped));
        EXPECT_EQ(popped.key, JobKey{3});
        EXPECT_EQ(env.slot_pool.stats().in_use, 1U);
        popped = JobSubmission{};
        EXPECT_EQ(env.slot_pool.stats().in_use, 0U);
    }

} // namespace
