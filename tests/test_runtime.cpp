#include <gtest/gtest.h>

#include <runtime/runtime.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <new>
#include <thread>
#include <utility>
#include <vector>

namespace {

    using fluxel::common::Error;
    using namespace fluxel::memory;
    using namespace fluxel::runtime;

    /** @brief 可控失败的 host 内存池，用于验证 SlotPool 构造期分配失败时的清理。 */
    class FailingMemoryPool final : public MemoryPool
    {
    public:
        std::atomic<bool> fail_allocations{false}; ///< 为 true 时模拟 allocate 抛异常。

    protected:
        /** @brief 可选地模拟分配失败，否则使用对齐 operator new。 */
        void* allocate(std::size_t bytes, std::size_t alignment) override
        {
            if (fail_allocations.load()) {
                throw Error("FailingMemoryPool: simulated allocation failure");
            }
            return ::operator new (bytes, std::align_val_t{alignment});
        }

        /** @brief 直接释放对齐内存。 */
        void deallocate(void* ptr, std::size_t, std::size_t alignment) noexcept override
        {
            ::operator delete (ptr, std::align_val_t{alignment});
        }
    };

    // 根据公开接口构造测试布局；header 与 payload 采用不同对齐以覆盖布局切片。
    SlotLayout make_layout()
    {
        return SlotLayout({
            {"header", 16, 8, MemoryLocation::Host},
            {"payload", 64, 32, MemoryLocation::Host},
        });
    }

    TEST(SlotPoolTest, AcquireReleaseGenerationAndStableWorkspace)
    {
        const SlotLayout layout = make_layout();
        HostMemoryPool pool;
        {
            SlotPool slots(pool, layout, 2);

            // 构造期只向 MemoryPool 预留一块 slab，容量为 2 时字节数为布局大小乘容量。
            EXPECT_EQ(slots.capacity(), 2u);
            EXPECT_EQ(&slots.pool(), &pool);
            EXPECT_EQ(slots.layout().required_bytes(), layout.required_bytes());
            EXPECT_EQ(pool.stats().active_reservations, 1u);
            EXPECT_EQ(pool.stats().active_bytes, layout.required_bytes() * 2u);

            // 第一个槽位应返回完整且对齐的 workspace，并可按布局切出子 buffer。
            Slot first = slots.try_acquire();
            ASSERT_TRUE(first.valid());
            EXPECT_EQ(first.size(), layout.required_bytes());
            EXPECT_EQ(first.alignment(), layout.max_alignment());
            EXPECT_EQ(reinterpret_cast<std::uintptr_t>(first.data()) % first.alignment(), 0u);
            EXPECT_EQ(first.bytes().size(), first.size());

            const SlotId first_id = first.id();
            void* first_data = first.data();
            ByteSpan payload = layout.view(first.bytes(), "payload");
            as_typed<std::uint32_t>(payload)[0] = 0x1234u;

            // 两个槽位地址不同且都保持对齐；占满后非阻塞获取失败并计数。
            Slot second = slots.try_acquire();
            ASSERT_TRUE(second.valid());
            EXPECT_NE(second.id().index, first_id.index);
            EXPECT_NE(second.data(), first_data);
            EXPECT_EQ(reinterpret_cast<std::uintptr_t>(second.data()) % second.alignment(), 0u);

            EXPECT_FALSE(slots.try_acquire().valid());
            const SlotPoolStats full = slots.stats();
            EXPECT_EQ(full.capacity, 2u);
            EXPECT_EQ(full.in_use, 2u);
            EXPECT_EQ(full.peak_in_use, 2u);
            EXPECT_EQ(full.total_acquires, 2u);
            EXPECT_EQ(full.acquire_failures, 1u);
            EXPECT_EQ(pool.stats().active_reservations, 1u);

            // release 清空句柄且幂等；再次获取复用同一 index/地址并推进 generation。
            first.release();
            EXPECT_FALSE(first.valid());
            EXPECT_EQ(first.bytes().size(), 0u);
            EXPECT_FALSE(first.id() == first_id);
            first.release(); // 幂等。

            Slot reused = slots.try_acquire();
            ASSERT_TRUE(reused.valid());
            EXPECT_EQ(reused.id().index, first_id.index);
            EXPECT_GT(reused.id().generation, first_id.generation);
            EXPECT_EQ(reused.data(), first_data); // 槽位地址固定复用。

            second.release();
            reused.release();
            const SlotPoolStats drained = slots.stats();
            EXPECT_EQ(drained.in_use, 0u);
            EXPECT_EQ(drained.total_releases, 3u);
            // slab 由 SlotPool 持有，槽位释放不会归还底层内存。
            EXPECT_EQ(pool.stats().active_reservations, 1u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
        EXPECT_EQ(pool.stats().active_bytes, 0u);
    }

    TEST(SlotPoolTest, MoveOnlyAndRaiiRelease)
    {
        HostMemoryPool pool;
        {
            SlotPool slots(pool, make_layout(), 1);
            SlotId acquired_id{};
            {
                Slot slot = slots.try_acquire();
                ASSERT_TRUE(slot.valid());
                acquired_id = slot.id();

                // 移动后源句柄失效，槽位所有权仍只在目标句柄上。
                Slot moved = std::move(slot);
                EXPECT_FALSE(slot.valid());
                EXPECT_TRUE(moved.valid());
                EXPECT_EQ(moved.id(), acquired_id);
                EXPECT_EQ(slots.stats().in_use, 1u);
            }
            // 离开作用域自动析构并归还槽位。
            EXPECT_EQ(slots.stats().in_use, 0u);

            Slot assigned;
            {
                Slot slot = slots.try_acquire();
                assigned = std::move(slot);
                EXPECT_FALSE(slot.valid());
            }
            EXPECT_TRUE(assigned.valid());
            assigned = Slot{}; // 移动赋值覆盖已有槽位时先归还旧槽位。
            EXPECT_EQ(slots.stats().in_use, 0u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, TryAcquireForTimeoutAndWakeup)
    {
        HostMemoryPool pool;
        SlotPool slots(pool, make_layout(), 1);

        // 占满时等待 15ms 超时，返回无效句柄并累计 acquire_failures。
        Slot held = slots.try_acquire();
        ASSERT_TRUE(held.valid());
        EXPECT_FALSE(slots.try_acquire_for(std::chrono::milliseconds(15)).valid());
        EXPECT_EQ(slots.stats().acquire_failures, 1u);

        // 后台等待者阻塞在条件变量上；归还槽位后应被唤醒并获得同一 index。
        Slot waiter_result;
        std::thread waiter([&] { waiter_result = slots.try_acquire_for(std::chrono::seconds(2)); });
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        held.release();
        waiter.join();

        ASSERT_TRUE(waiter_result.valid());
        EXPECT_EQ(waiter_result.id().index, 0u);
        EXPECT_EQ(slots.stats().in_use, 1u);
    }

    TEST(SlotPoolTest, AllocationFailureDuringConstructionCleansUp)
    {
        // 构造期底层分配失败不应留下 reservation 或半初始化槽位。
        FailingMemoryPool pool;
        pool.fail_allocations.store(true);
        EXPECT_THROW((void)SlotPool(pool, make_layout(), 2), Error);
        EXPECT_EQ(pool.stats().active_reservations, 0u);

        // 关闭故障后可正常构造，且析构时归还 slab。
        pool.fail_allocations.store(false);
        {
            SlotPool slots(pool, make_layout(), 2);
            Slot first = slots.try_acquire();
            Slot second = slots.try_acquire();
            ASSERT_TRUE(first.valid());
            ASSERT_TRUE(second.valid());
            EXPECT_EQ(slots.stats().in_use, 2u);
            EXPECT_EQ(pool.stats().active_reservations, 1u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, RejectsInvalidConstruction)
    {
        // 容量 0 与不支持的 location 均应在构造期拒绝，且不占用底层内存。
        HostMemoryPool pool;
        EXPECT_THROW((void)SlotPool(pool, make_layout(), 0), Error);

        SlotLayout device_layout({{"iq", 16, 8, MemoryLocation::Device}});
        EXPECT_THROW((void)SlotPool(pool, device_layout, 1), Error);
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, EmptyLayoutSlotRemainsValid)
    {
        // 空布局不申请 slab，但槽位名额仍可正常占用和释放。
        HostMemoryPool pool;
        SlotPool slots(pool, SlotLayout{}, 1);
        EXPECT_EQ(pool.stats().active_reservations, 0u);

        Slot slot = slots.try_acquire();
        ASSERT_TRUE(slot.valid());
        EXPECT_EQ(slot.id().index, 0u);
        EXPECT_EQ(slot.size(), 0u);
        EXPECT_EQ(slot.alignment(), 0u);
        EXPECT_EQ(slot.data(), nullptr);
        EXPECT_TRUE(slot.bytes().empty());

        slot.release();
        EXPECT_FALSE(slot.valid());
        EXPECT_EQ(slots.stats().in_use, 0u);
        EXPECT_EQ(slots.stats().total_releases, 1u);
    }

    TEST(SlotPoolTest, MultithreadedContention)
    {
        // 多线程在有限容量下等待/归还；每个线程写入自己的 payload，RAII 自动释放。
        HostMemoryPool pool;
        constexpr std::size_t capacity = 3;
        {
            SlotPool slots(pool, make_layout(), capacity);

            constexpr int thread_count = 4;
            constexpr int iterations = 500;
            std::atomic<int> failures{0};
            std::vector<std::thread> threads;
            threads.reserve(thread_count);
            for (int t = 0; t < thread_count; ++t) {
                threads.emplace_back([&] {
                    for (int i = 0; i < iterations; ++i) {
                        try {
                            Slot slot = slots.try_acquire_for(std::chrono::seconds(2));
                            if (!slot.valid()) {
                                ++failures;
                                continue;
                            }
                            auto payload = slots.layout().view(slot.bytes(), "payload");
                            as_typed<std::uint32_t>(payload)[0] = static_cast<std::uint32_t>(i);
                        } catch (...) {
                            ++failures;
                        }
                    }
                });
            }
            for (std::thread& thread : threads) {
                thread.join();
            }

            EXPECT_EQ(failures.load(), 0);
            const SlotPoolStats stats = slots.stats();
            EXPECT_EQ(stats.in_use, 0u);
            EXPECT_LE(stats.peak_in_use, capacity);
            EXPECT_EQ(stats.total_acquires, static_cast<std::uint64_t>(thread_count * iterations));
            EXPECT_EQ(stats.total_releases, stats.total_acquires);
            EXPECT_EQ(pool.stats().active_reservations, 1u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

} // namespace
