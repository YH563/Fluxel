#include <gtest/gtest.h>

#include "common/common.hpp"

#include <chrono>
#include <cstdint>
#include <utility>

namespace {

    using fluxel::common::BoundedQueue;
    using fluxel::common::BoundedQueueStats;
    using fluxel::common::DataKey;
    using fluxel::common::DataKeyHash;
    using fluxel::common::DropPolicy;
    using fluxel::common::Error;
    using fluxel::common::RingBuffer;

    TEST(DataKeyTest, EqualityAndHash)
    {
        const DataKey a{7};
        const DataKey b{7};
        const DataKey c{8};
        const DataKeyHash hash;
        EXPECT_TRUE(a == b);
        EXPECT_FALSE(a == c);
        EXPECT_EQ(hash(a), hash(b));
        EXPECT_NE(hash(a), hash(c));
    }

    TEST(RingBufferTest, RejectsZeroCapacity) { EXPECT_THROW(RingBuffer<int>(0), Error); }

    TEST(RingBufferTest, PreservesFifoOrderAcrossWrap)
    {
        RingBuffer<int> ring(3);
        EXPECT_TRUE(ring.empty());
        EXPECT_EQ(ring.size(), 0U);
        EXPECT_EQ(ring.capacity(), 3U);

        EXPECT_TRUE(ring.push_back(1));
        EXPECT_TRUE(ring.push_back(2));
        EXPECT_TRUE(ring.push_back(3));
        EXPECT_TRUE(ring.full());
        EXPECT_FALSE(ring.push_back(4));
        EXPECT_EQ(ring.front(), 1);

        int out = 0;
        ASSERT_TRUE(ring.pop_front(out));
        EXPECT_EQ(out, 1);
        ASSERT_TRUE(ring.pop_front(out));
        EXPECT_EQ(out, 2);

        // 绕回后继续使用剩余尾部空间与前端槽位。 Wraps around and reuses tail and front slots.
        EXPECT_TRUE(ring.push_back(4));
        EXPECT_TRUE(ring.push_back(5));
        ASSERT_TRUE(ring.pop_front(out));
        EXPECT_EQ(out, 3);
        ASSERT_TRUE(ring.pop_front(out));
        EXPECT_EQ(out, 4);
        ASSERT_TRUE(ring.pop_front(out));
        EXPECT_EQ(out, 5);
        EXPECT_FALSE(ring.pop_front(out));
        EXPECT_TRUE(ring.empty());

        EXPECT_TRUE(ring.push_back(6));
        ring.clear();
        EXPECT_TRUE(ring.empty());
        EXPECT_EQ(ring.size(), 0U);
        EXPECT_FALSE(ring.pop_front(out));
    }

    TEST(BoundedQueueTest, DropOldestWithPlainInt)
    {
        BoundedQueue<int> queue(2, DropPolicy::DropOldest);
        EXPECT_EQ(queue.capacity(), 2U);

        auto first = queue.push(1);
        EXPECT_TRUE(first.accepted);
        EXPECT_FALSE(first.evicted);
        EXPECT_TRUE(queue.push(2).accepted);

        auto third = queue.push(3);
        EXPECT_TRUE(third.accepted);
        EXPECT_TRUE(third.evicted);
        ASSERT_TRUE(third.evicted_item.has_value());
        EXPECT_EQ(*third.evicted_item, 1);

        BoundedQueueStats stats = queue.stats();
        EXPECT_EQ(stats.depth, 2U);
        EXPECT_EQ(stats.peak_depth, 2U);
        EXPECT_EQ(stats.total_pushes, 3U);
        EXPECT_EQ(stats.dropped_oldest, 1U);
        EXPECT_EQ(stats.dropped_newest, 0U);

        int out = 0;
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out, 2);
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out, 3);
        EXPECT_FALSE(queue.try_pop(out));
        EXPECT_EQ(queue.stats().total_pops, 2U);
    }

    TEST(BoundedQueueTest, StampsEnqueuedAtWhenPresent)
    {
        struct Timed
        {
            std::int32_t value = 0;
            std::chrono::steady_clock::time_point enqueued_at{};
        };

        BoundedQueue<Timed> queue(2, DropPolicy::DropNewest);
        Timed item;
        item.value = 7;
        item.enqueued_at = std::chrono::steady_clock::time_point{};
        EXPECT_TRUE(queue.push(std::move(item)).accepted);
        EXPECT_FALSE(item.enqueued_at == std::chrono::steady_clock::time_point{});

        Timed out;
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out.value, 7);
        EXPECT_NE(out.enqueued_at, std::chrono::steady_clock::time_point{});
    }

    TEST(BoundedQueueTest, DropNewestRejectsAndKeepsIncoming)
    {
        BoundedQueue<int> queue(1, DropPolicy::DropNewest);
        EXPECT_TRUE(queue.push(10).accepted);

        int incoming = 20;
        auto rejected = queue.push(std::move(incoming));
        EXPECT_FALSE(rejected.accepted);
        EXPECT_FALSE(rejected.evicted);
        EXPECT_EQ(incoming, 20); // 被拒绝时入参不被移走。 Rejected push leaves argument intact.
        EXPECT_EQ(queue.stats().dropped_newest, 1U);

        queue.close();
        EXPECT_TRUE(queue.closed());
        EXPECT_FALSE(queue.try_push(30).accepted);
        int out = 0;
        ASSERT_TRUE(queue.try_pop(out));
        EXPECT_EQ(out, 10);
        EXPECT_FALSE(queue.try_pop(out));
    }

} // namespace
