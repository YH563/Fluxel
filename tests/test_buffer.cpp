#include <gtest/gtest.h>

#include "buffer/buffer.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <new>
#include <thread>
#include <utility>
#include <vector>

namespace {

    using fluxel::common::DataKey;
    using fluxel::common::Error;
    using namespace fluxel::memory;
    using namespace fluxel::buffer;

    /// 可控失败的 host 内存池，验证 SlotPool 构造失败清理。 Host pool with controllable failure.
    class FailingMemoryPool final : public MemoryPool
    {
    public:
        std::atomic<int> fail_on_call{0}; ///< 第 N 次 allocate 抛异常；0 不失败。 Throws on Nth.
        std::atomic<int> allocate_calls{0}; ///< 累计调用次数。 Allocate call count.

    protected:
        /// 在指定调用次数抛异常，否则用对齐 new。 Throws on given call; else aligned new.
        void* allocate(std::size_t bytes, std::size_t alignment) override
        {
            const int call = allocate_calls.fetch_add(1) + 1;
            if (fail_on_call.load() == call) {
                throw Error("FailingMemoryPool: simulated allocation failure");
            }
            return ::operator new (bytes, std::align_val_t{alignment});
        }

        /// 直接释放对齐内存。 Frees aligned memory.
        void deallocate(void* ptr, std::size_t, std::size_t alignment) noexcept override
        {
            ::operator delete (ptr, std::align_val_t{alignment});
        }
    };

    Layout make_layout_a() { return Layout{96, 32, MemoryLocation::Host}; }
    Layout make_layout_b() { return Layout{16, 8, MemoryLocation::Host}; }
    Layout make_unknown_layout() { return Layout{8, 4, MemoryLocation::Host}; }

    TEST(SlotPoolTest, MultiRegionSharesMemoryPoolAndAcquire)
    {
        const Layout layout_a = make_layout_a();
        const Layout layout_b = make_layout_b();
        const std::size_t size_a = layout_a.bytes;
        const std::size_t size_b = layout_b.bytes;
        const LayoutId id_a{0};
        const LayoutId id_b{1};

        HostMemoryPool pool;
        {
            SlotPool slots(pool, {{layout_a, 2}, {layout_b, 3}});

            // 每个 layout 各自预留 slab，共享分配器。
            // Each layout reserves a slab from the shared MemoryPool.
            EXPECT_EQ(slots.layout_count(), 2u);
            EXPECT_EQ(&slots.pool(), &pool);
            ASSERT_TRUE(slots.find_layout(layout_a).has_value());
            EXPECT_EQ(*slots.find_layout(layout_a), id_a);
            ASSERT_TRUE(slots.find_layout(layout_b).has_value());
            EXPECT_EQ(*slots.find_layout(layout_b), id_b);
            EXPECT_FALSE(slots.find_layout(make_unknown_layout()).has_value());
            EXPECT_EQ(slots.capacity(id_a), 2u);
            EXPECT_EQ(slots.capacity(id_b), 3u);
            EXPECT_EQ(slots.layout(id_a).bytes, size_a);
            EXPECT_EQ(slots.layout(id_b).bytes, size_b);
            EXPECT_THROW((void)slots.layout(LayoutId{}), Error);
            EXPECT_THROW((void)slots.capacity(LayoutId{2}), Error);

            const SlotPoolStats initial = slots.stats();
            EXPECT_EQ(initial.layout_count, 2u);
            EXPECT_EQ(initial.capacity, 5u);
            EXPECT_EQ(initial.in_use, 0u);
            EXPECT_EQ(initial.peak_in_use, 0u);
            EXPECT_EQ(pool.stats().active_reservations, 2u);
            EXPECT_EQ(pool.stats().active_bytes, size_a * 2u + size_b * 3u);

            // 从两个区域取槽位，布局、对齐与地址互不混淆。
            // Slots from both regions keep layouts, alignments, and addresses separate.
            Slot a0 = slots.try_acquire(id_a);
            ASSERT_TRUE(a0.valid());
            EXPECT_EQ(a0.layout_id(), id_a);
            EXPECT_EQ(a0.id().index, 0u);
            EXPECT_EQ(&a0.layout(), &slots.layout(id_a));
            EXPECT_EQ(a0.size(), size_a);
            EXPECT_EQ(a0.alignment(), layout_a.alignment);
            EXPECT_EQ(reinterpret_cast<std::uintptr_t>(a0.data()) % a0.alignment(), 0u);
            as_typed<std::uint32_t>(a0.bytes())[0] = 0x1234u;

            Slot b0 = slots.try_acquire(id_b);
            ASSERT_TRUE(b0.valid());
            EXPECT_EQ(b0.layout_id(), id_b);
            EXPECT_EQ(b0.id().index, 0u);
            EXPECT_EQ(b0.size(), size_b);
            EXPECT_EQ(b0.alignment(), layout_b.alignment);
            EXPECT_NE(b0.data(), a0.data());
            EXPECT_EQ(reinterpret_cast<std::uintptr_t>(b0.data()) % b0.alignment(), 0u);
            as_typed<std::uint32_t>(b0.bytes())[0] = 0x5678u;

            // 各区域容量独立：占满 A 不影响 B。 Capacity is per region: filling A leaves B.
            Slot a1 = slots.try_acquire(id_a);
            Slot b1 = slots.try_acquire(id_b);
            Slot b2 = slots.try_acquire(id_b);
            ASSERT_TRUE(a1.valid());
            ASSERT_TRUE(b1.valid());
            ASSERT_TRUE(b2.valid());
            EXPECT_FALSE(slots.try_acquire(id_a).valid());

            SlotPoolStats full = slots.stats();
            EXPECT_EQ(full.in_use, 5u);
            EXPECT_EQ(full.peak_in_use, 5u);
            EXPECT_EQ(full.total_acquires, 5u);
            EXPECT_EQ(full.acquire_failures, 1u);
            EXPECT_EQ(pool.stats().active_reservations, 2u);
            EXPECT_EQ(pool.stats().active_bytes, size_a * 2u + size_b * 3u);

            // 释放后同区域复用地址并推进 generation，slab 仍归池。
            // Release reuses the address and bumps generation; slab stays in the pool.
            const SlotId old_id = a0.id();
            void* old_data = a0.data();
            a0.release();
            Slot a0_again = slots.try_acquire(id_a);
            ASSERT_TRUE(a0_again.valid());
            EXPECT_EQ(a0_again.layout_id(), id_a);
            EXPECT_EQ(a0_again.id().index, old_id.index);
            EXPECT_GT(a0_again.id().generation, old_id.generation);
            EXPECT_EQ(a0_again.data(), old_data);
            EXPECT_EQ(pool.stats().active_reservations, 2u);
        }

        EXPECT_EQ(pool.stats().active_reservations, 0u);
        EXPECT_EQ(pool.stats().active_bytes, 0u);
    }

    TEST(SlotPoolTest, SharedHandleRefCountAndRaiiRelease)
    {
        HostMemoryPool pool;
        {
            SlotPool slots(pool, {{make_layout_a(), 1}});
            const LayoutId id{0};

            Slot first = slots.try_acquire(id);
            ASSERT_TRUE(first.valid());
            const SlotId first_id = first.id();
            void* first_data = first.data();

            // 拷贝只增加引用计数，不改变占用数。 Copy increments refs without changing in-use.
            Slot copy = first;
            Slot assigned;
            assigned = copy;
            EXPECT_EQ(copy.id(), first_id);
            EXPECT_EQ(copy.layout_id(), id);
            EXPECT_EQ(copy.data(), first_data);
            EXPECT_EQ(&copy.layout(), &slots.layout(id));
            EXPECT_EQ(slots.stats().in_use, 1u);

            first.release();
            EXPECT_FALSE(first.valid());
            EXPECT_EQ(first.id(), SlotId{});
            EXPECT_FALSE(first.layout_id().valid());
            EXPECT_THROW((void)first.layout(), Error);
            EXPECT_TRUE(copy.valid());
            EXPECT_TRUE(assigned.valid());
            EXPECT_EQ(slots.stats().in_use, 1u);

            // 仍有共享句柄时槽位不能再次发出。 Slot cannot be reused while shared handles exist.
            EXPECT_FALSE(slots.try_acquire(id).valid());
            copy.release();
            EXPECT_TRUE(assigned.valid());
            EXPECT_EQ(slots.stats().in_use, 1u);
            EXPECT_FALSE(slots.try_acquire(id).valid());

            // 最后引用销毁后才归还，随后可复用地址。
            // Released only after the last ref dies; the address can then be reused.
            assigned = Slot{};
            EXPECT_EQ(slots.stats().in_use, 0u);
            Slot reused = slots.try_acquire(id);
            ASSERT_TRUE(reused.valid());
            EXPECT_EQ(reused.id().index, first_id.index);
            EXPECT_GT(reused.id().generation, first_id.generation);
            EXPECT_EQ(reused.data(), first_data);
            reused.release();
            EXPECT_EQ(slots.stats().in_use, 0u);
            EXPECT_EQ(slots.stats().total_acquires, 2u);
            EXPECT_EQ(slots.stats().total_releases, 2u);
            EXPECT_EQ(slots.stats().acquire_failures, 2u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, CopyAssignmentReleasesOldReference)
    {
        HostMemoryPool pool;
        {
            SlotPool slots(pool, {{make_layout_a(), 2}});
            const LayoutId id{0};

            Slot s1 = slots.try_acquire(id);
            Slot s2 = slots.try_acquire(id);
            ASSERT_TRUE(s1.valid());
            ASSERT_TRUE(s2.valid());
            EXPECT_NE(s1.id().index, s2.id().index);
            EXPECT_EQ(slots.stats().in_use, 2u);

            // 拷贝赋值先释放 s1 旧槽位，再共享 s2。 Copy assign frees s1's slot, then shares s2's.
            s1 = s2;
            EXPECT_EQ(s1.id(), s2.id());
            EXPECT_EQ(s1.data(), s2.data());
            EXPECT_EQ(slots.stats().in_use, 1u);

            // 被释放的旧槽位可被其他获取者复用。 Freed slot can be reused by another acquirer.
            Slot s3 = slots.try_acquire(id);
            ASSERT_TRUE(s3.valid());
            EXPECT_EQ(slots.stats().in_use, 2u);

            s1 = s1; // 自赋值不应释放引用。 Self-assignment must not release the reference.
            EXPECT_TRUE(s1.valid());
            EXPECT_EQ(slots.stats().in_use, 2u);
            s1.release();
            s2.release();
            s3.release();
            EXPECT_EQ(slots.stats().in_use, 0u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, MoveTransfersSharedReference)
    {
        HostMemoryPool pool;
        {
            SlotPool slots(pool, {{make_layout_a(), 1}});
            const LayoutId id{0};

            Slot source = slots.try_acquire(id);
            ASSERT_TRUE(source.valid());
            const SlotId source_id = source.id();

            Slot moved = std::move(source);
            EXPECT_FALSE(source.valid());
            EXPECT_TRUE(moved.valid());
            EXPECT_EQ(moved.id(), source_id);
            EXPECT_EQ(slots.stats().in_use, 1u);

            Slot target;
            target = std::move(moved);
            EXPECT_FALSE(moved.valid());
            EXPECT_TRUE(target.valid());
            EXPECT_EQ(target.id(), source_id);
            EXPECT_EQ(slots.stats().in_use, 1u);
            target.release();
            EXPECT_EQ(slots.stats().in_use, 0u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, TryAcquireForTimeoutAndWakeupPerRegion)
    {
        HostMemoryPool pool;
        SlotPool slots(pool, {{make_layout_a(), 1}, {make_layout_b(), 1}});
        const LayoutId id_a{0};
        const LayoutId id_b{1};

        // A 占满时非阻塞与等待超时均失败，不影响 B。
        // Full A fails both non-blocking and timed waits; B stays available.
        Slot held_a = slots.try_acquire(id_a);
        ASSERT_TRUE(held_a.valid());
        EXPECT_FALSE(slots.try_acquire(id_a).valid());
        EXPECT_FALSE(slots.try_acquire_for(id_a, std::chrono::milliseconds(15)).valid());
        EXPECT_EQ(slots.stats().acquire_failures, 2u);

        Slot held_b = slots.try_acquire(id_b);
        ASSERT_TRUE(held_b.valid());
        EXPECT_EQ(slots.stats().in_use, 2u);

        // 后台等待 A 的线程在归还后取得同 index 新 generation。
        // Waiting thread gets the same index with a new generation after release.
        Slot waiter_result;
        std::thread waiter(
            [&] { waiter_result = slots.try_acquire_for(id_a, std::chrono::seconds(2)); });
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        const SlotId old_id = held_a.id();
        held_a.release();
        waiter.join();

        ASSERT_TRUE(waiter_result.valid());
        EXPECT_EQ(waiter_result.layout_id(), id_a);
        EXPECT_EQ(waiter_result.id().index, old_id.index);
        EXPECT_GT(waiter_result.id().generation, old_id.generation);
        EXPECT_EQ(slots.stats().in_use, 2u);
        waiter_result.release();
        held_b.release();
        EXPECT_EQ(slots.stats().in_use, 0u);
    }

    TEST(SlotPoolTest, AllocationFailureDuringConstructionCleansUp)
    {
        FailingMemoryPool pool;
        const Layout layout_a = make_layout_a();
        const Layout layout_b = make_layout_b();

        // 第二个区域分配失败时回滚第一个区域 slab。
        // Second-region allocation failure rolls back the first region's slab.
        pool.fail_on_call.store(2);
        EXPECT_THROW((void)SlotPool(pool, {{layout_a, 2}, {layout_b, 1}}), Error);
        EXPECT_EQ(pool.stats().active_reservations, 0u);
        EXPECT_EQ(pool.stats().active_bytes, 0u);

        pool.fail_on_call.store(0);
        {
            SlotPool slots(pool, {{layout_a, 2}, {layout_b, 1}});
            EXPECT_EQ(pool.stats().active_reservations, 2u);
            Slot a = slots.try_acquire(LayoutId{0});
            Slot b = slots.try_acquire(LayoutId{1});
            ASSERT_TRUE(a.valid());
            ASSERT_TRUE(b.valid());
            EXPECT_EQ(slots.stats().in_use, 2u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, RejectsInvalidConstruction)
    {
        HostMemoryPool pool;
        const Layout layout_a = make_layout_a();

        EXPECT_THROW((void)SlotPool(pool, std::vector<LayoutRegionSpec>{}), Error);
        EXPECT_THROW((void)SlotPool(pool, {{layout_a, 0}}), Error);
        EXPECT_THROW((void)SlotPool(pool, {{layout_a, 1}, {layout_a, 2}}), Error);

        const Layout device_layout{16, 8, MemoryLocation::Device};
        EXPECT_THROW((void)SlotPool(pool, {{device_layout, 1}}), Error);
        EXPECT_THROW((void)SlotPool(pool, {{Layout{16, 3, MemoryLocation::Host}, 1}}), Error);

        const std::size_t too_many = std::numeric_limits<std::size_t>::max() / layout_a.bytes + 1u;
        EXPECT_THROW((void)SlotPool(pool, {{layout_a, too_many}}), Error);
        EXPECT_EQ(pool.stats().active_reservations, 0u);

        SlotPool slots(pool, {{layout_a, 1}});
        EXPECT_THROW((void)slots.try_acquire(LayoutId{}), Error);
        EXPECT_THROW((void)slots.try_acquire(LayoutId{1}), Error);
        EXPECT_THROW((void)slots.try_acquire_for(LayoutId{}, std::chrono::seconds(1)), Error);
        EXPECT_THROW((void)slots.layout(LayoutId{}), Error);
        EXPECT_THROW((void)slots.capacity(LayoutId{1}), Error);
        EXPECT_EQ(pool.stats().active_reservations, 1u);
    }

    TEST(SlotPoolTest, EmptyLayoutRegionRemainsValid)
    {
        const Layout layout_b = make_layout_b();
        HostMemoryPool pool;
        {
            SlotPool slots(pool, {{Layout{}, 2}, {layout_b, 1}});
            const LayoutId empty_id{0};
            const LayoutId nonempty_id{1};

            // 空布局区域不申请内存，但保留独立槽位名额。
            // Empty-layout region requests no memory but keeps its own slot capacity.
            EXPECT_EQ(slots.layout_count(), 2u);
            EXPECT_EQ(slots.capacity(empty_id), 2u);
            EXPECT_EQ(pool.stats().active_reservations, 1u);
            EXPECT_EQ(pool.stats().active_bytes, layout_b.bytes);
            ASSERT_TRUE(slots.find_layout(Layout{}).has_value());
            EXPECT_EQ(*slots.find_layout(Layout{}), empty_id);
            EXPECT_TRUE(slots.layout(empty_id).empty());

            Slot empty = slots.try_acquire(empty_id);
            ASSERT_TRUE(empty.valid());
            EXPECT_EQ(empty.layout_id(), empty_id);
            EXPECT_EQ(empty.id().index, 0u);
            EXPECT_EQ(empty.size(), 0u);
            EXPECT_EQ(empty.alignment(), 0u);
            EXPECT_EQ(empty.data(), nullptr);
            EXPECT_TRUE(empty.bytes().empty());
            EXPECT_EQ(empty.layout().bytes, 0u);
            empty.bind_key(DataKey{5});
            EXPECT_TRUE(empty.has_key());
            EXPECT_EQ(empty.key(), DataKey{5});

            Slot empty_copy = empty;
            empty.release();
            EXPECT_FALSE(empty.valid());
            EXPECT_TRUE(empty_copy.valid());
            EXPECT_EQ(slots.stats().in_use, 1u);
            empty_copy.release();
            EXPECT_EQ(slots.stats().in_use, 0u);

            Slot empty_again = slots.try_acquire(empty_id);
            ASSERT_TRUE(empty_again.valid());
            EXPECT_EQ(empty_again.id().index, 0u);
            EXPECT_GT(empty_again.id().generation, 1u);
            EXPECT_FALSE(empty_again.has_key());

            Slot nonempty = slots.try_acquire(nonempty_id);
            ASSERT_TRUE(nonempty.valid());
            EXPECT_EQ(nonempty.size(), layout_b.bytes);
            EXPECT_NE(nonempty.data(), nullptr);
            EXPECT_EQ(pool.stats().active_reservations, 1u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, SlotKeyBindingLifecycleAndReuse)
    {
        HostMemoryPool pool;
        {
            SlotPool slots(pool, {{make_layout_a(), 2}});
            const LayoutId id{0};

            Slot first = slots.try_acquire(id);
            ASSERT_TRUE(first.valid());
            EXPECT_FALSE(first.has_key());
            EXPECT_EQ(first.key(), DataKey{});
            EXPECT_THROW(Slot{}.bind_key(DataKey{1}), Error);

            first.bind_key(DataKey{42});
            EXPECT_TRUE(first.has_key());
            EXPECT_EQ(first.key(), DataKey{42});
            EXPECT_THROW(first.bind_key(DataKey{43}), Error);
            EXPECT_EQ(first.key(), DataKey{42});

            // 拷贝共享 key；同 layout 不同 key 可共存。
            // Copies share the key; different keys coexist in one layout region.
            Slot copy = first;
            EXPECT_TRUE(copy.has_key());
            EXPECT_EQ(copy.key(), DataKey{42});
            copy.release();
            EXPECT_TRUE(first.has_key());

            Slot other = slots.try_acquire(id);
            ASSERT_TRUE(other.valid());
            EXPECT_FALSE(other.has_key());
            other.bind_key(DataKey{7});
            EXPECT_EQ(first.key(), DataKey{42});
            EXPECT_EQ(other.key(), DataKey{7});

            // 最后引用释放后复用槽位，旧 key 清空，可绑定新 key。
            // Reuse clears the old key and allows binding a new one.
            const SlotId old_id = first.id();
            first.release();
            Slot reused = slots.try_acquire(id);
            ASSERT_TRUE(reused.valid());
            EXPECT_EQ(reused.id().index, old_id.index);
            EXPECT_GT(reused.id().generation, old_id.generation);
            EXPECT_FALSE(reused.has_key());
            EXPECT_EQ(reused.key(), DataKey{});
            reused.bind_key(DataKey{99});
            EXPECT_EQ(reused.key(), DataKey{99});

            other.release();
            reused.release();
            EXPECT_EQ(slots.stats().in_use, 0u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, MultithreadedSharedHandles)
    {
        HostMemoryPool pool;
        constexpr std::size_t capacity_a = 2;
        constexpr std::size_t capacity_b = 1;
        {
            SlotPool slots(pool, {{make_layout_a(), capacity_a}, {make_layout_b(), capacity_b}});
            const LayoutId id_a{0};
            const LayoutId id_b{1};

            constexpr int thread_count = 4;
            constexpr int iterations = 500;
            std::atomic<int> failures{0};
            std::vector<std::thread> threads;
            threads.reserve(thread_count);
            for (int t = 0; t < thread_count; ++t) {
                threads.emplace_back([&, t] {
                    for (int i = 0; i < iterations; ++i) {
                        const LayoutId layout_id = ((t + i) % 2 == 0) ? id_a : id_b;
                        try {
                            Slot slot = slots.try_acquire_for(layout_id, std::chrono::seconds(2));
                            if (!slot.valid()) {
                                ++failures;
                                continue;
                            }
                            Slot copy = slot;
                            as_typed<std::uint32_t>(slot.bytes())[0] =
                                static_cast<std::uint32_t>(i);
                            copy.release();
                            slot.release();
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
            EXPECT_LE(stats.peak_in_use, capacity_a + capacity_b);
            EXPECT_EQ(stats.total_acquires, static_cast<std::uint64_t>(thread_count * iterations));
            EXPECT_EQ(stats.total_releases, stats.total_acquires);
            EXPECT_EQ(pool.stats().active_reservations, 2u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

} // namespace
