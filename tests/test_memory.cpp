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
        // 可写/只读视图都按元素类型校验大小与对齐。
        // Both writable and read-only views validate size and alignment against the element type.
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

        // 字节数不是元素大小整数倍时拒绝转换。
        // Rejects conversion when the byte count is not a multiple of the element size.
        std::array<std::byte, 3> short_bytes{};
        EXPECT_THROW((void)as_typed<std::int32_t>(ByteSpan(short_bytes)), Error);

        // 首地址未按 T 对齐时拒绝转换。
        // Rejects conversion when the base address is not aligned for T.
        alignas(64) std::array<std::byte, 64> aligned{};
        EXPECT_THROW((void)as_typed<std::uint32_t>(ByteSpan(aligned).subspan(1, 8)), Error);
    }

    TEST(SlotLayoutTest, ComputesOffsetsAndValidates)
    {
        // 偏移按各 buffer alignment 排布，总大小再对齐到最大 alignment。
        // Offsets follow each buffer's alignment, and the total size is rounded up to the maximum
        // alignment.
        SlotLayout layout({
            {"a", 10, 8, MemoryLocation::Host},
            {"b", 20, 64, MemoryLocation::Host},
            {"c", 5, 1, MemoryLocation::Host},
        });
        EXPECT_EQ(layout.buffer_count(), 3u);
        EXPECT_EQ(layout.offset_of("a"), 0u);
        EXPECT_EQ(layout.offset_of("b"), 64u);
        EXPECT_EQ(layout.offset_of("c"), 84u);
        EXPECT_EQ(layout.max_alignment(), 64u);
        EXPECT_EQ(layout.required_bytes(), 128u);

        const auto b_index = layout.index_of("b");
        ASSERT_TRUE(b_index.has_value());
        EXPECT_EQ(*b_index, 1u);

        // 缺失名称与非法 buffer 描述在查询或构造期报错。
        // Missing names and invalid buffer descriptors raise errors during lookup or construction.
        EXPECT_THROW((void)layout.offset_of("missing"), Error);

        auto make_duplicate = [] {
            return SlotLayout({
                {"a", 8, 8, MemoryLocation::Host},
                {"a", 8, 8, MemoryLocation::Host},
            });
        };
        EXPECT_THROW((void)make_duplicate(), Error);
        EXPECT_THROW((void)SlotLayout({{"a", 0, 8, MemoryLocation::Host}}), Error);
        EXPECT_THROW((void)SlotLayout({{"a", 8, 3, MemoryLocation::Host}}), Error);

        // 空布局不占用内存也没有偏移。
        // An empty layout occupies no memory and has no offsets.
        SlotLayout empty;
        EXPECT_EQ(empty.buffer_count(), 0u);
        EXPECT_EQ(empty.required_bytes(), 0u);
    }

    TEST(MemoryPoolTest, ReservationRaIIAndReuse)
    {
        HostMemoryPool pool;
        EXPECT_EQ(pool.stats().active_reservations, 0u);

        // 覆盖对齐、统计与 RAII/move 后归还。
        // Covers alignment, stats, and release through RAII/move.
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

            // 移动后源句柄失效，目标接管同一地址；reset 后立即归还。
            // After a move, the source handle becomes invalid and the target takes over the same
            // address; reset releases it immediately.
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

        // 同形状再次预留应命中缓存块。
        // A second reservation with the same shape should hit a cached block.
        {
            MemoryReservation reused = pool.reserve(100, 64);
            EXPECT_EQ(reused.data(), first_ptr);
            EXPECT_GE(pool.stats().reused_blocks, 1u);
        }

        // 非法大小/对齐不产生有效预留。
        // Invalid size or alignment produces no valid reservation.
        EXPECT_THROW((void)pool.reserve(0, 8), Error);
        EXPECT_THROW((void)pool.reserve(8, 0), Error);
        EXPECT_THROW((void)pool.reserve(8, 3), Error);
    }

    TEST(SlotLayoutTest, ViewsFromReservation)
    {
        // 用一次整块预留承载整个布局，并从同一 storage 切出各 buffer 视图。
        // Uses one whole-block reservation for the entire layout and slices each buffer view from
        // the same storage.
        SlotLayout layout({
            {"header", 16, 8, MemoryLocation::Host},
            {"payload", 24, 32, MemoryLocation::Host},
        });
        HostMemoryPool pool;

        {
            MemoryReservation reservation =
                pool.reserve(layout.required_bytes(), layout.max_alignment());
            ASSERT_TRUE(reservation.valid());
            EXPECT_EQ(reservation.size(), layout.required_bytes());
            EXPECT_EQ(reservation.alignment(), layout.max_alignment());
            EXPECT_EQ(pool.stats().active_reservations, 1u);

            ByteSpan header = layout.view(reservation.bytes(), "header");
            ByteSpan payload = layout.view(reservation.bytes(), "payload");
            EXPECT_EQ(header.size(), 16u);
            EXPECT_EQ(payload.size(), 24u);
            auto header_typed = as_typed<std::int32_t>(header);
            auto payload_typed = as_typed<std::uint32_t>(payload);
            header_typed[0] = 42;
            payload_typed[0] = 7;
            EXPECT_EQ(header_typed[0], 42);
            EXPECT_EQ(payload_typed[0], 7u);
            EXPECT_EQ(reinterpret_cast<std::uintptr_t>(payload.data()) % 32, 0u);

            // storage 过小或名称缺失时 view 必须拒绝返回越界切片。
            // view must reject out-of-bounds slices when storage is too small or the name is
            // missing.
            EXPECT_THROW(
                (void)layout.view(reservation.bytes().first(reservation.size() - 1), "header"),
                Error);
            EXPECT_THROW((void)layout.view(reservation.bytes(), "missing"), Error);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(MemoryPoolTest, MultithreadedReservations)
    {
        // 多线程并发 reserve/release，统计与剩余计数最终应完全归零。
        // Concurrent reserve/release across threads; stats and outstanding counts must end at
        // zero.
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
