#include <gtest/gtest.h>

#include "memory/memory.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <thread>
#include <vector>

namespace {

    using fluxel::common::Error;
    using namespace fluxel::memory;

    TEST(TypedSpanTest, ConvertsAndValidates)
    {
        // 读写视图都按元素类型校验大小与对齐。 Both views validate size and alignment for T.
        std::array<std::int32_t, 3> values{1, 2, 3};
        ByteSpan bytes = std::as_writable_bytes(std::span<std::int32_t>(values));
        auto typed = as_typed<std::int32_t>(bytes);
        EXPECT_EQ(typed.size(), 3u);
        EXPECT_EQ(typed[1], 2);

        const std::array<std::int32_t, 2> const_values{4, 5};
        ConstByteSpan const_bytes = std::as_bytes(std::span<const std::int32_t>(const_values));
        auto const_typed = as_typed<std::int32_t>(const_bytes);
        EXPECT_EQ(const_typed.size(), 2u);
        EXPECT_EQ(const_typed[1], 5);

        // 字节数非元素大小整数倍时拒绝。 Rejects byte counts not a multiple of the element size.
        std::array<std::byte, 3> short_bytes{};
        EXPECT_THROW((void)as_typed<std::int32_t>(ByteSpan(short_bytes)), Error);

        // 首地址未按 T 对齐时拒绝。 Rejects base addresses not aligned for T.
        alignas(64) std::array<std::byte, 64> aligned{};
        EXPECT_THROW((void)as_typed<std::uint32_t>(ByteSpan(aligned).subspan(1, 8)), Error);
    }

    TEST(LayoutTest, DerivesFromTypeAndValidatesEmpty)
    {
        struct Sample
        {
            std::uint32_t id;
            double value;
        };
        const Layout layout = layout_of<Sample>();
        EXPECT_EQ(layout.bytes, sizeof(Sample));
        EXPECT_EQ(layout.alignment, alignof(Sample));
        EXPECT_EQ(layout.location, MemoryLocation::Host);
        EXPECT_FALSE(layout.empty());

        const Layout empty;
        EXPECT_TRUE(empty.empty());
        EXPECT_EQ(empty.bytes, 0u);
        const Layout host_a{64, 16, MemoryLocation::Host};
        const Layout host_b{64, 16, MemoryLocation::Host};
        const Layout host_c{64, 8, MemoryLocation::Host};
        EXPECT_EQ(host_a, host_b);
        EXPECT_NE(host_a, host_c);
    }

    TEST(MemoryPoolTest, ReservationRaIIAndReuse)
    {
        HostMemoryPool pool;
        EXPECT_EQ(pool.stats().active_reservations, 0u);

        // 覆盖对齐、统计与 RAII/move 归还。 Covers alignment, stats, and RAII/move release.
        void* first_ptr = nullptr;
        {
            MemoryReservation reservation = pool.reserve(100, 64);
            first_ptr = reservation.data();
            ASSERT_TRUE(reservation.valid());
            EXPECT_EQ(reservation.size(), 100u);
            EXPECT_EQ(reservation.alignment(), 64u);
            EXPECT_EQ(reservation.bytes().size(), 100u);
            EXPECT_EQ(reinterpret_cast<std::uintptr_t>(reservation.data()) % 64, 0u);

            const MemoryPoolStats active = pool.stats();
            EXPECT_EQ(active.active_reservations, 1u);
            EXPECT_EQ(active.active_bytes, 100u);
            EXPECT_EQ(active.total_reservations, 1u);
            EXPECT_EQ(active.peak_active_bytes, 100u);

            // 移动后源句柄失效，目标接管地址；reset 立即归还。
            // After a move the source becomes invalid, target takes the address; reset releases.
            MemoryReservation moved = std::move(reservation);
            EXPECT_FALSE(reservation.valid());
            EXPECT_TRUE(moved.valid());
            EXPECT_EQ(moved.data(), first_ptr);

            MemoryReservation assigned;
            assigned = std::move(moved);
            EXPECT_FALSE(moved.valid());
            EXPECT_TRUE(assigned.valid());
            assigned.reset();
            EXPECT_FALSE(assigned.valid());
            EXPECT_EQ(pool.stats().active_reservations, 0u);
            EXPECT_EQ(pool.stats().active_bytes, 0u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);

        // 同形状再次预留命中缓存块。 Same-shape reservation hits a cached block.
        {
            MemoryReservation reused = pool.reserve(100, 64);
            EXPECT_EQ(reused.data(), first_ptr);
            EXPECT_GE(pool.stats().reused_blocks, 1u);
        }

        // 非法大小/对齐不产生有效预留。 Invalid size or alignment yields no valid reservation.
        EXPECT_THROW((void)pool.reserve(0, 8), Error);
        EXPECT_THROW((void)pool.reserve(8, 0), Error);
        EXPECT_THROW((void)pool.reserve(8, 3), Error);
    }

    TEST(MemoryPoolTest, MultithreadedReservations)
    {
        // 多线程并发 reserve/release，最终统计与计数归零。
        // Concurrent reserve/release across threads; stats and counts end at zero.
        HostMemoryPool pool;
        constexpr int thread_count = 4;
        constexpr int iterations = 1500;
        std::atomic<int> failures{0};
        std::vector<std::thread> threads;
        threads.reserve(thread_count);
        for (int t = 0; t < thread_count; ++t) {
            threads.emplace_back([&] {
                try {
                    for (int i = 0; i < iterations; ++i) {
                        MemoryReservation reservation = pool.reserve(64, 64);
                        if (!reservation.valid() || reservation.size() != 64) {
                            ++failures;
                        }
                    }
                } catch (...) {
                    ++failures;
                }
            });
        }
        for (std::thread& thread : threads) {
            thread.join();
        }
        EXPECT_EQ(failures.load(), 0);
        const MemoryPoolStats stats = pool.stats();
        EXPECT_EQ(stats.active_reservations, 0u);
        EXPECT_EQ(stats.active_bytes, 0u);
        EXPECT_EQ(stats.total_reservations, static_cast<std::uint64_t>(thread_count * iterations));
    }

} // namespace
