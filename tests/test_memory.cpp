#include <gtest/gtest.h>

#include <memory/memory.hpp>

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

        std::array<std::byte, 3> short_bytes{};
        EXPECT_THROW((void)as_typed<std::int32_t>(ByteSpan(short_bytes)), Error);

        alignas(64) std::array<std::byte, 64> aligned{};
        EXPECT_THROW((void)as_typed<std::uint32_t>(ByteSpan(aligned).subspan(1, 8)), Error);
    }

    TEST(SlotLayoutTest, ComputesOffsetsAndValidates)
    {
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

        SlotLayout empty;
        EXPECT_EQ(empty.buffer_count(), 0u);
        EXPECT_EQ(empty.required_bytes(), 0u);
    }

    TEST(MemoryPoolTest, ReservationRaIIAndReuse)
    {
        HostMemoryPool pool;
        EXPECT_EQ(pool.stats().active_reservations, 0u);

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

        {
            MemoryReservation reused = pool.reserve(100, 64);
            EXPECT_EQ(reused.data(), first_ptr);
            EXPECT_GE(pool.stats().reused_blocks, 1u);
        }

        EXPECT_THROW((void)pool.reserve(0, 8), Error);
        EXPECT_THROW((void)pool.reserve(8, 0), Error);
        EXPECT_THROW((void)pool.reserve(8, 3), Error);
    }

    TEST(SlotMemoryProviderTest, ReservesLayoutAndValidatesLocations)
    {
        SlotLayout layout({
            {"header", 16, 8, MemoryLocation::Host},
            {"payload", 24, 32, MemoryLocation::Host},
        });
        HostMemoryPool pool;
        SlotMemoryProvider provider(pool, layout);

        {
            MemoryReservation reservation = provider.reserve();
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

            EXPECT_THROW(
                (void)layout.view(reservation.bytes().first(reservation.size() - 1), "header"),
                Error);
            EXPECT_THROW((void)layout.view(reservation.bytes(), "missing"), Error);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);

        SlotMemoryProvider empty_provider(pool, SlotLayout{});
        MemoryReservation empty = empty_provider.reserve();
        EXPECT_FALSE(empty.valid());
        EXPECT_EQ(pool.stats().active_reservations, 0u);

        SlotLayout device_layout({{"iq", 16, 8, MemoryLocation::Device}});
        EXPECT_THROW((void)SlotMemoryProvider(pool, device_layout), Error);
    }

    TEST(MemoryPoolTest, MultithreadedReservations)
    {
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
