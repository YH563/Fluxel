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

    using fluxel::common::Error;
    using namespace fluxel::memory;
    using namespace fluxel::buffer;

    /** @brief 可控失败的 host 内存池，用于验证 SlotPool 构造期分配失败时的清理。 */
    /// A controllable-failure host memory pool for verifying cleanup when SlotPool allocation
    /// fails during construction.
    class FailingMemoryPool final : public MemoryPool
    {
    public:
        std::atomic<int> fail_on_call{0}; ///< 第 N 次 allocate 抛异常；0 表示不失败。
        // Throws on the Nth allocate call; 0 means never fail.
        std::atomic<int> allocate_calls{0}; ///< 累计 allocate 调用次数。
        // Total number of allocate calls.

    protected:
        /** @brief 在指定调用次数抛异常，否则使用对齐 operator new。 */
        /// Throws on the specified call count; otherwise uses aligned operator new.
        void* allocate(std::size_t bytes, std::size_t alignment) override
        {
            const int call = allocate_calls.fetch_add(1) + 1;
            if (fail_on_call.load() == call) {
                throw Error("FailingMemoryPool: simulated allocation failure");
            }
            return ::operator new (bytes, std::align_val_t{alignment});
        }

        /** @brief 直接释放对齐内存。 */
        /// Directly frees aligned memory.
        void deallocate(void* ptr, std::size_t, std::size_t alignment) noexcept override
        {
            ::operator delete (ptr, std::align_val_t{alignment});
        }
    };

    // 两种不同的测试布局：A 含两个 buffer/两种对齐，B 更小且对齐不同。
    // Two different test layouts: A has two buffers with two alignments, while B is smaller with
    // a different alignment.
    SlotLayout make_layout_a()
    {
        return SlotLayout({
            {"header", 16, 8, MemoryLocation::Host},
            {"payload", 64, 32, MemoryLocation::Host},
        });
    }

    SlotLayout make_layout_b()
    {
        return SlotLayout({
            {"iq", 16, 8, MemoryLocation::Host},
        });
    }

    SlotLayout make_unknown_layout()
    {
        return SlotLayout({
            {"other", 8, 8, MemoryLocation::Host},
        });
    }

    TEST(SlotPoolTest, MultiClassSharesMemoryPoolAndAcquire)
    {
        const SlotLayout layout_a = make_layout_a();
        const SlotLayout layout_b = make_layout_b();
        const std::size_t size_a = layout_a.required_bytes();
        const std::size_t size_b = layout_b.required_bytes();
        const SlotClassId id_a{0};
        const SlotClassId id_b{1};

        HostMemoryPool pool;
        {
            SlotPool slots(pool, {{layout_a, 2}, {layout_b, 3}});

            // 每个非空布局各自向同一个 MemoryPool 预留一块 slab，彼此独立但共享分配器。
            // Each non-empty layout reserves its own slab from the same MemoryPool; slabs are
            // independent but share the allocator.
            EXPECT_EQ(slots.class_count(), 2u);
            EXPECT_EQ(&slots.pool(), &pool);
            ASSERT_TRUE(slots.find_class(layout_a).has_value());
            EXPECT_EQ(*slots.find_class(layout_a), id_a);
            ASSERT_TRUE(slots.find_class(layout_b).has_value());
            EXPECT_EQ(*slots.find_class(layout_b), id_b);
            EXPECT_FALSE(slots.find_class(make_unknown_layout()).has_value());
            EXPECT_EQ(slots.capacity(id_a), 2u);
            EXPECT_EQ(slots.capacity(id_b), 3u);
            EXPECT_EQ(slots.layout(id_a).required_bytes(), size_a);
            EXPECT_EQ(slots.layout(id_b).required_bytes(), size_b);
            EXPECT_THROW((void)slots.layout(SlotClassId{}), Error);
            EXPECT_THROW((void)slots.capacity(SlotClassId{2}), Error);

            const SlotPoolStats initial = slots.stats();
            EXPECT_EQ(initial.class_count, 2u);
            EXPECT_EQ(initial.capacity, 5u);
            EXPECT_EQ(initial.in_use, 0u);
            EXPECT_EQ(initial.peak_in_use, 0u);
            EXPECT_EQ(pool.stats().active_reservations, 2u);
            EXPECT_EQ(pool.stats().active_bytes, size_a * 2u + size_b * 3u);

            // 从两个 class 获取槽位，确认布局、对齐和地址互不混淆。
            // Acquires slots from both classes and verifies their layouts, alignments, and
            // addresses do not interfere.
            Slot a0 = slots.try_acquire(id_a);
            ASSERT_TRUE(a0.valid());
            EXPECT_EQ(a0.class_id(), id_a);
            EXPECT_EQ(a0.id().index, 0u);
            EXPECT_EQ(&a0.layout(), &slots.layout(id_a));
            EXPECT_EQ(a0.size(), size_a);
            EXPECT_EQ(a0.alignment(), layout_a.max_alignment());
            EXPECT_EQ(reinterpret_cast<std::uintptr_t>(a0.data()) % a0.alignment(), 0u);
            ByteSpan a_payload = a0.layout().view(a0.bytes(), "payload");
            as_typed<std::uint32_t>(a_payload)[0] = 0x1234u;

            Slot b0 = slots.try_acquire(id_b);
            ASSERT_TRUE(b0.valid());
            EXPECT_EQ(b0.class_id(), id_b);
            EXPECT_EQ(b0.id().index, 0u);
            EXPECT_EQ(b0.size(), size_b);
            EXPECT_EQ(b0.alignment(), layout_b.max_alignment());
            EXPECT_NE(b0.data(), a0.data());
            EXPECT_EQ(reinterpret_cast<std::uintptr_t>(b0.data()) % b0.alignment(), 0u);
            ByteSpan b_iq = b0.layout().view(b0.bytes(), "iq");
            as_typed<std::uint32_t>(b_iq)[0] = 0x5678u;

            // 各 class 容量独立：只把 A 占满，B 仍然可以获取。
            // Capacity is independent per class: filling only A still allows acquiring from B.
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

            // 释放后同一 class 复用同一地址并推进 generation；slab 仍由池持有。
            // After release, the same class reuses the same address and advances the generation;
            // the slab remains owned by the pool.
            const SlotId old_id = a0.id();
            void* old_data = a0.data();
            a0.release();
            Slot a0_again = slots.try_acquire(id_a);
            ASSERT_TRUE(a0_again.valid());
            EXPECT_EQ(a0_again.class_id(), id_a);
            EXPECT_EQ(a0_again.id().index, old_id.index);
            EXPECT_GT(a0_again.id().generation, old_id.generation);
            EXPECT_EQ(a0_again.data(), old_data);
            EXPECT_EQ(pool.stats().active_reservations, 2u);
        }

        // 池析构时所有 class slab 都归还给共享 MemoryPool。
        // When the pool is destroyed, all class slabs are returned to the shared MemoryPool.
        EXPECT_EQ(pool.stats().active_reservations, 0u);
        EXPECT_EQ(pool.stats().active_bytes, 0u);
    }

    TEST(SlotPoolTest, SharedHandleRefCountAndRaiiRelease)
    {
        HostMemoryPool pool;
        {
            SlotPool slots(pool, {{make_layout_a(), 1}});
            const SlotClassId id{0};

            Slot first = slots.try_acquire(id);
            ASSERT_TRUE(first.valid());
            const SlotId first_id = first.id();
            void* first_data = first.data();

            // 拷贝只增加同一槽位的引用计数，不改变池内占用数。
            // Copying only increments the reference count of the same slot and does not change
            // the in-use count.
            Slot copy = first;
            Slot assigned;
            assigned = copy;
            EXPECT_EQ(copy.id(), first_id);
            EXPECT_EQ(copy.class_id(), id);
            EXPECT_EQ(copy.data(), first_data);
            EXPECT_EQ(&copy.layout(), &slots.layout(id));
            EXPECT_EQ(slots.stats().in_use, 1u);

            first.release();
            EXPECT_FALSE(first.valid());
            EXPECT_EQ(first.id(), SlotId{});
            EXPECT_FALSE(first.class_id().valid());
            EXPECT_THROW((void)first.layout(), Error);
            EXPECT_TRUE(copy.valid());
            EXPECT_TRUE(assigned.valid());
            EXPECT_EQ(slots.stats().in_use, 1u);

            // 仍有其他共享句柄时不能把槽位再次发出。
            // The slot cannot be handed out again while other shared handles still exist.
            EXPECT_FALSE(slots.try_acquire(id).valid());
            copy.release();
            EXPECT_TRUE(assigned.valid());
            EXPECT_EQ(slots.stats().in_use, 1u);
            EXPECT_FALSE(slots.try_acquire(id).valid());

            // 最后一个引用销毁后槽位才归还，之后可复用同一地址。
            // The slot is only released after the last reference is destroyed, after which the
            // same address can be reused.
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
            const SlotClassId id{0};

            Slot s1 = slots.try_acquire(id);
            Slot s2 = slots.try_acquire(id);
            ASSERT_TRUE(s1.valid());
            ASSERT_TRUE(s2.valid());
            EXPECT_NE(s1.id().index, s2.id().index);
            EXPECT_EQ(slots.stats().in_use, 2u);

            // 拷贝赋值先释放 s1 原先持有的槽位，再共享 s2 的槽位。
            // Copy assignment first releases the slot previously held by s1, then shares s2's
            // slot.
            s1 = s2;
            EXPECT_EQ(s1.id(), s2.id());
            EXPECT_EQ(s1.data(), s2.data());
            EXPECT_EQ(slots.stats().in_use, 1u);

            // 被释放的旧槽位现在可以被其他获取者复用。
            // The released old slot can now be reused by another acquirer.
            Slot s3 = slots.try_acquire(id);
            ASSERT_TRUE(s3.valid());
            EXPECT_EQ(slots.stats().in_use, 2u);

            s1 = s1; // 自赋值不应释放引用。
            // Self-assignment must not release the reference.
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
            const SlotClassId id{0};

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

    TEST(SlotPoolTest, TryAcquireForTimeoutAndWakeupPerClass)
    {
        HostMemoryPool pool;
        SlotPool slots(pool, {{make_layout_a(), 1}, {make_layout_b(), 1}});
        const SlotClassId id_a{0};
        const SlotClassId id_b{1};

        // A 占满时非阻塞与等待超时均失败，但不影响 B 获取。
        // When A is full, both non-blocking acquisition and timed waits fail, without affecting
        // acquisition from B.
        Slot held_a = slots.try_acquire(id_a);
        ASSERT_TRUE(held_a.valid());
        EXPECT_FALSE(slots.try_acquire(id_a).valid());
        EXPECT_FALSE(slots.try_acquire_for(id_a, std::chrono::milliseconds(15)).valid());
        EXPECT_EQ(slots.stats().acquire_failures, 2u);

        Slot held_b = slots.try_acquire(id_b);
        ASSERT_TRUE(held_b.valid());
        EXPECT_EQ(slots.stats().in_use, 2u);

        // 后台等待 A 的线程在槽位归还后获得同一 index 的新 generation。
        // A background thread waiting on A receives a new generation of the same index after the
        // slot is returned.
        Slot waiter_result;
        std::thread waiter(
            [&] { waiter_result = slots.try_acquire_for(id_a, std::chrono::seconds(2)); });
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        const SlotId old_id = held_a.id();
        held_a.release();
        waiter.join();

        ASSERT_TRUE(waiter_result.valid());
        EXPECT_EQ(waiter_result.class_id(), id_a);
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
        const SlotLayout layout_a = make_layout_a();
        const SlotLayout layout_b = make_layout_b();

        // 第二个 class 分配失败时，第一个 class 已预留的 slab 也必须回滚。
        // If allocation for the second class fails, the slab already reserved for the first class
        // must also be rolled back.
        pool.fail_on_call.store(2);
        EXPECT_THROW((void)SlotPool(pool, {{layout_a, 2}, {layout_b, 1}}), Error);
        EXPECT_EQ(pool.stats().active_reservations, 0u);
        EXPECT_EQ(pool.stats().active_bytes, 0u);

        // 关闭故障后可正常构造，且析构时归还全部 class slab。
        // Construction succeeds once the failure is cleared, and destruction returns all class
        // slabs.
        pool.fail_on_call.store(0);
        {
            SlotPool slots(pool, {{layout_a, 2}, {layout_b, 1}});
            EXPECT_EQ(pool.stats().active_reservations, 2u);
            Slot a = slots.try_acquire(SlotClassId{0});
            Slot b = slots.try_acquire(SlotClassId{1});
            ASSERT_TRUE(a.valid());
            ASSERT_TRUE(b.valid());
            EXPECT_EQ(slots.stats().in_use, 2u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, RejectsInvalidConstruction)
    {
        HostMemoryPool pool;
        const SlotLayout layout_a = make_layout_a();

        EXPECT_THROW((void)SlotPool(pool, std::vector<SlotClassSpec>{}), Error);
        EXPECT_THROW((void)SlotPool(pool, {{layout_a, 0}}), Error);
        EXPECT_THROW((void)SlotPool(pool, {{layout_a, 1}, {layout_a, 2}}), Error);

        SlotLayout device_layout({{"iq", 16, 8, MemoryLocation::Device}});
        EXPECT_THROW((void)SlotPool(pool, {{device_layout, 1}}), Error);

        const std::size_t too_many =
            std::numeric_limits<std::size_t>::max() / layout_a.required_bytes() + 1u;
        EXPECT_THROW((void)SlotPool(pool, {{layout_a, too_many}}), Error);
        EXPECT_EQ(pool.stats().active_reservations, 0u);

        SlotPool slots(pool, {{layout_a, 1}});
        EXPECT_THROW((void)slots.try_acquire(SlotClassId{}), Error);
        EXPECT_THROW((void)slots.try_acquire(SlotClassId{1}), Error);
        EXPECT_THROW((void)slots.try_acquire_for(SlotClassId{}, std::chrono::seconds(1)), Error);
        EXPECT_THROW((void)slots.layout(SlotClassId{}), Error);
        EXPECT_THROW((void)slots.capacity(SlotClassId{1}), Error);
        EXPECT_EQ(pool.stats().active_reservations, 1u);
    }

    TEST(SlotPoolTest, EmptyLayoutClassRemainsValid)
    {
        const SlotLayout layout_b = make_layout_b();
        HostMemoryPool pool;
        {
            SlotPool slots(pool, {{SlotLayout{}, 2}, {layout_b, 1}});
            const SlotClassId empty_id{0};
            const SlotClassId nonempty_id{1};

            // 空布局 class 不向 MemoryPool 申请内存，但仍有独立槽位名额。
            // An empty-layout class requests no memory from MemoryPool but still has its own slot
            // capacity.
            EXPECT_EQ(slots.class_count(), 2u);
            EXPECT_EQ(slots.capacity(empty_id), 2u);
            EXPECT_EQ(pool.stats().active_reservations, 1u);
            EXPECT_EQ(pool.stats().active_bytes, layout_b.required_bytes());
            ASSERT_TRUE(slots.find_class(SlotLayout{}).has_value());
            EXPECT_EQ(*slots.find_class(SlotLayout{}), empty_id);

            Slot empty = slots.try_acquire(empty_id);
            ASSERT_TRUE(empty.valid());
            EXPECT_EQ(empty.class_id(), empty_id);
            EXPECT_EQ(empty.id().index, 0u);
            EXPECT_EQ(empty.size(), 0u);
            EXPECT_EQ(empty.alignment(), 0u);
            EXPECT_EQ(empty.data(), nullptr);
            EXPECT_TRUE(empty.bytes().empty());
            EXPECT_EQ(empty.layout().required_bytes(), 0u);

            Slot empty_copy = empty;
            empty.release();
            EXPECT_FALSE(empty.valid());
            EXPECT_TRUE(empty_copy.valid());
            EXPECT_EQ(slots.stats().in_use, 1u);
            empty_copy.release();
            EXPECT_EQ(slots.stats().in_use, 0u);

            // 空布局槽位释放后同样复用 index 并推进 generation。
            // Released empty-layout slots likewise reuse the index and advance the generation.
            Slot empty_again = slots.try_acquire(empty_id);
            ASSERT_TRUE(empty_again.valid());
            EXPECT_EQ(empty_again.id().index, 0u);
            EXPECT_GT(empty_again.id().generation, 1u);

            Slot nonempty = slots.try_acquire(nonempty_id);
            ASSERT_TRUE(nonempty.valid());
            EXPECT_EQ(nonempty.size(), layout_b.required_bytes());
            EXPECT_NE(nonempty.data(), nullptr);
            EXPECT_EQ(pool.stats().active_reservations, 1u);
        }
        EXPECT_EQ(pool.stats().active_reservations, 0u);
    }

    TEST(SlotPoolTest, MultithreadedSharedHandles)
    {
        // 多线程在两个 class 间并发获取/拷贝/释放；每个线程写入自己的 payload。
        // Multiple threads concurrently acquire/copy/release across two classes; each thread
        // writes its own payload.
        HostMemoryPool pool;
        constexpr std::size_t capacity_a = 2;
        constexpr std::size_t capacity_b = 1;
        {
            SlotPool slots(pool, {{make_layout_a(), capacity_a}, {make_layout_b(), capacity_b}});
            const SlotClassId id_a{0};
            const SlotClassId id_b{1};

            constexpr int thread_count = 4;
            constexpr int iterations = 500;
            std::atomic<int> failures{0};
            std::vector<std::thread> threads;
            threads.reserve(thread_count);
            for (int t = 0; t < thread_count; ++t) {
                threads.emplace_back([&, t] {
                    for (int i = 0; i < iterations; ++i) {
                        const SlotClassId class_id = ((t + i) % 2 == 0) ? id_a : id_b;
                        try {
                            Slot slot = slots.try_acquire_for(class_id, std::chrono::seconds(2));
                            if (!slot.valid()) {
                                ++failures;
                                continue;
                            }
                            Slot copy = slot;
                            if (class_id == id_a) {
                                auto payload = slot.layout().view(slot.bytes(), "payload");
                                as_typed<std::uint32_t>(payload)[0] = static_cast<std::uint32_t>(i);
                            } else {
                                auto iq = slot.layout().view(slot.bytes(), "iq");
                                as_typed<std::uint32_t>(iq)[0] = static_cast<std::uint32_t>(i);
                            }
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
