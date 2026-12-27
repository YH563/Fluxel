#include <gtest/gtest.h>

#include <execution/execution.hpp>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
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

    /** @brief 提供 host 内存池、单 class SlotPool 与槽位获取辅助的测试夹具。 */
    class JobTestFixture : public ::testing::Test
    {
    protected:
        HostMemoryPool memory_pool;               ///< 底层 host 内存池。
        SlotLayout layout = make_host_layout(64); ///< 单 buffer host 布局。
        SlotPool slot_pool{memory_pool, std::vector<SlotClassSpec>{SlotClassSpec{layout, 8}}};
        SlotClassId class_id = *slot_pool.find_class(layout); ///< 测试用 class。

        /** @brief 从测试 class 获取一个槽位。 */
        Slot acquire() { return slot_pool.try_acquire(class_id); }
    };

    TEST_F(JobTestFixture, ExposesBindingsAndInitialState)
    {
        Slot in0 = acquire();
        Slot in1 = acquire();
        Slot out0 = acquire();
        Slot out1 = acquire();
        Slot ws = acquire();
        ASSERT_TRUE(in0.valid());
        ASSERT_TRUE(in1.valid());
        ASSERT_TRUE(out0.valid());
        ASSERT_TRUE(out1.valid());
        ASSERT_TRUE(ws.valid());

        const SlotId in0_id = in0.id();
        const SlotId in1_id = in1.id();
        const SlotId out0_id = out0.id();
        const SlotId out1_id = out1.id();
        const SlotId ws_id = ws.id();
        const auto enqueued_at = std::chrono::steady_clock::now();

        std::vector<JobPortBinding> inputs{{0, in0}, {1, in1}};
        std::vector<JobPortBinding> outputs{{0, out0}, {1, out1}};
        Job job(JobId{7}, JobKey{42}, 3, std::move(inputs), std::move(outputs), std::move(ws),
                enqueued_at);

        EXPECT_EQ(job.id(), JobId{7});
        EXPECT_TRUE(job.id().valid());
        EXPECT_EQ(job.key(), JobKey{42});
        EXPECT_EQ(job.node_id(), 3U);
        EXPECT_EQ(job.state(), JobState::Queued);
        EXPECT_FALSE(is_terminal(job.state()));
        EXPECT_TRUE(job.error().empty());

        ASSERT_EQ(job.inputs().size(), 2U);
        EXPECT_EQ(job.inputs()[0].port_index, 0U);
        EXPECT_EQ(job.inputs()[1].port_index, 1U);
        EXPECT_EQ(job.inputs()[0].slot.id(), in0_id);
        EXPECT_EQ(job.inputs()[1].slot.id(), in1_id);

        ASSERT_EQ(job.outputs().size(), 2U);
        EXPECT_EQ(job.outputs()[0].port_index, 0U);
        EXPECT_EQ(job.outputs()[1].port_index, 1U);
        EXPECT_EQ(job.outputs()[0].slot.id(), out0_id);
        EXPECT_EQ(job.outputs()[1].slot.id(), out1_id);

        EXPECT_EQ(job.input(0), &job.inputs()[0]);
        EXPECT_EQ(job.input(1), &job.inputs()[1]);
        EXPECT_EQ(job.input(2), nullptr);
        EXPECT_EQ(job.output(0), &job.outputs()[0]);
        EXPECT_EQ(job.output(1), &job.outputs()[1]);
        EXPECT_EQ(job.output(2), nullptr);

        EXPECT_TRUE(job.workspace().valid());
        EXPECT_EQ(job.workspace().id(), ws_id);

        EXPECT_EQ(job.timing().enqueued, enqueued_at);
        EXPECT_EQ(job.timing().dispatched, std::chrono::steady_clock::time_point{});
        EXPECT_EQ(job.timing().started, std::chrono::steady_clock::time_point{});
        EXPECT_EQ(job.timing().completed, std::chrono::steady_clock::time_point{});
    }

    TEST_F(JobTestFixture, AllowsEmptyWorkspace)
    {
        Slot in = acquire();
        Slot out = acquire();
        const SlotId in_id = in.id();
        const SlotId out_id = out.id();

        Job job(JobId{1}, JobKey{1}, 0, std::vector<JobPortBinding>{{0, std::move(in)}},
                std::vector<JobPortBinding>{{0, std::move(out)}});

        EXPECT_FALSE(job.workspace().valid());
        ASSERT_TRUE(job.input(0) != nullptr);
        ASSERT_TRUE(job.output(0) != nullptr);
        EXPECT_EQ(job.input(0)->slot.id(), in_id);
        EXPECT_EQ(job.output(0)->slot.id(), out_id);
    }

    TEST(JobTest, AcceptsSlotsFromDifferentClasses)
    {
        HostMemoryPool memory_pool;
        SlotLayout input_layout = make_host_layout(32, 8);
        SlotLayout output_layout = make_host_layout(64, 32);
        SlotPool slot_pool(memory_pool,
                           std::vector<SlotClassSpec>{SlotClassSpec{input_layout, 2},
                                                      SlotClassSpec{output_layout, 2}});
        const SlotClassId input_class = *slot_pool.find_class(input_layout);
        const SlotClassId output_class = *slot_pool.find_class(output_layout);

        Slot in = slot_pool.try_acquire(input_class);
        Slot out = slot_pool.try_acquire(output_class);
        ASSERT_TRUE(in.valid());
        ASSERT_TRUE(out.valid());

        Job job(JobId{2}, JobKey{9}, 1, std::vector<JobPortBinding>{{0, std::move(in)}},
                std::vector<JobPortBinding>{{0, std::move(out)}}, Slot{});

        ASSERT_TRUE(job.input(0) != nullptr);
        ASSERT_TRUE(job.output(0) != nullptr);
        EXPECT_EQ(job.input(0)->slot.class_id(), input_class);
        EXPECT_EQ(job.output(0)->slot.class_id(), output_class);
        EXPECT_EQ(job.input(0)->slot.size(), 32U);
        EXPECT_EQ(job.output(0)->slot.size(), 64U);
    }

    TEST_F(JobTestFixture, RejectsInvalidBindingsAndReleasesSlots)
    {
        // 无效 JobId 在构造入口直接拒绝。
        EXPECT_THROW(Job(JobId{0}, JobKey{1}, 0, {}, {}, Slot{}), Error);

        // 端口下标必须从 0 开始稠密有序；构造失败时已移入的槽位引用要随之释放。
        {
            Slot in = acquire();
            std::vector<JobPortBinding> inputs{{1, std::move(in)}};
            EXPECT_THROW(Job(JobId{1}, JobKey{1}, 0, std::move(inputs), {}, Slot{}), Error);
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);

        {
            Slot out = acquire();
            std::vector<JobPortBinding> outputs{{1, std::move(out)}};
            EXPECT_THROW(Job(JobId{1}, JobKey{1}, 0, {}, std::move(outputs), Slot{}), Error);
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);

        // 绑定槽位不能是空句柄。
        {
            std::vector<JobPortBinding> inputs{{0, Slot{}}};
            EXPECT_THROW(Job(JobId{1}, JobKey{1}, 0, std::move(inputs), {}, Slot{}), Error);
        }

        // 输出槽位互相重复被拒绝。
        {
            Slot out = acquire();
            std::vector<JobPortBinding> outputs{{0, out}, {1, std::move(out)}};
            EXPECT_THROW(Job(JobId{1}, JobKey{1}, 0, {}, std::move(outputs), Slot{}), Error);
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);

        // 输出与输入重叠（v1 禁 in-place）。
        {
            Slot shared = acquire();
            std::vector<JobPortBinding> inputs{{0, shared}};
            std::vector<JobPortBinding> outputs{{0, std::move(shared)}};
            EXPECT_THROW(Job(JobId{1}, JobKey{1}, 0, std::move(inputs), std::move(outputs), Slot{}),
                         Error);
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);

        // 输出与 workspace 重叠被拒绝。
        {
            Slot out = acquire();
            Slot ws = out;
            std::vector<JobPortBinding> outputs{{0, std::move(out)}};
            EXPECT_THROW(Job(JobId{1}, JobKey{1}, 0, {}, std::move(outputs), std::move(ws)), Error);
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);

        // workspace 与输入重叠被拒绝。
        {
            Slot in = acquire();
            Slot ws = in;
            std::vector<JobPortBinding> inputs{{0, std::move(in)}};
            EXPECT_THROW(Job(JobId{1}, JobKey{1}, 0, std::move(inputs), {}, std::move(ws)), Error);
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);

        // 输入槽位之间允许只读共享同一物理槽位。
        {
            Slot in = acquire();
            std::vector<JobPortBinding> inputs{{0, in}, {1, std::move(in)}};
            Job job(JobId{1}, JobKey{1}, 0, std::move(inputs), {}, Slot{});
            ASSERT_TRUE(job.input(0) != nullptr);
            ASSERT_TRUE(job.input(1) != nullptr);
            EXPECT_EQ(job.input(0)->slot.id(), job.input(1)->slot.id());
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);
    }

    TEST(JobTest, EnforcesStateTransitions)
    {
        const auto t0 = std::chrono::steady_clock::now();
        const auto t1 = t0 + std::chrono::milliseconds(1);
        const auto t2 = t0 + std::chrono::milliseconds(3);

        Job job(JobId{1}, JobKey{1}, 0, {}, {}, Slot{});
        EXPECT_EQ(job.state(), JobState::Queued);
        EXPECT_FALSE(is_terminal(job.state()));
        EXPECT_THROW(job.mark_completed(t1, t2), Error);
        EXPECT_THROW(job.mark_failed("not running", t1, t2), Error);
        EXPECT_EQ(job.state(), JobState::Queued);

        job.mark_running(t0);
        EXPECT_EQ(job.state(), JobState::Running);
        EXPECT_FALSE(is_terminal(job.state()));
        EXPECT_EQ(job.timing().dispatched, t0);
        EXPECT_THROW(job.mark_running(t0), Error);
        EXPECT_THROW(job.mark_dropped("too late", t0), Error);
        EXPECT_EQ(job.state(), JobState::Running);

        job.mark_completed(t1, t2);
        EXPECT_EQ(job.state(), JobState::Completed);
        EXPECT_TRUE(is_terminal(job.state()));
        EXPECT_EQ(job.timing().started, t1);
        EXPECT_EQ(job.timing().completed, t2);
        EXPECT_TRUE(job.error().empty());
        EXPECT_THROW(job.mark_running(t0), Error);
        EXPECT_THROW(job.mark_completed(t1, t2), Error);
        EXPECT_THROW(job.mark_failed("again", t1, t2), Error);
        EXPECT_THROW(job.mark_dropped("again", t2), Error);
        EXPECT_EQ(job.state(), JobState::Completed);
        EXPECT_EQ(job.timing().started, t1);
        EXPECT_EQ(job.timing().completed, t2);
    }

    TEST(JobTest, RecordsFailureAndDropDiagnostics)
    {
        const auto t0 = std::chrono::steady_clock::now();
        const auto t1 = t0 + std::chrono::milliseconds(1);
        const auto t2 = t0 + std::chrono::milliseconds(2);
        const auto t3 = t0 + std::chrono::milliseconds(3);

        Job failed(JobId{2}, JobKey{5}, 1, {}, {}, Slot{});
        failed.mark_running(t0);
        failed.mark_failed("inference failed", t1, t2);
        EXPECT_EQ(failed.state(), JobState::Failed);
        EXPECT_TRUE(is_terminal(failed.state()));
        EXPECT_EQ(failed.error(), "inference failed");
        EXPECT_EQ(failed.timing().dispatched, t0);
        EXPECT_EQ(failed.timing().started, t1);
        EXPECT_EQ(failed.timing().completed, t2);
        EXPECT_THROW(failed.mark_completed(t1, t2), Error);
        EXPECT_THROW(failed.mark_failed("again", t1, t2), Error);

        Job dropped(JobId{3}, JobKey{6}, 1, {}, {}, Slot{});
        dropped.mark_dropped("queue full", t3);
        EXPECT_EQ(dropped.state(), JobState::Dropped);
        EXPECT_TRUE(is_terminal(dropped.state()));
        EXPECT_EQ(dropped.error(), "queue full");
        EXPECT_EQ(dropped.timing().completed, t3);
        EXPECT_THROW(dropped.mark_running(t0), Error);
        EXPECT_THROW(dropped.mark_dropped("again", t3), Error);
    }

    TEST_F(JobTestFixture, HoldsSlotReferencesUntilDestruction)
    {
        Slot input_copy;
        SlotId input_id;
        {
            Slot in = acquire();
            Slot out = acquire();
            input_id = in.id();
            input_copy = in;

            Job job(JobId{1}, JobKey{1}, 0, std::vector<JobPortBinding>{{0, std::move(in)}},
                    std::vector<JobPortBinding>{{0, std::move(out)}}, Slot{});
            EXPECT_EQ(slot_pool.stats().in_use, 2U);
            ASSERT_TRUE(job.input(0) != nullptr);
            EXPECT_EQ(job.input(0)->slot.id(), input_id);
        }
        // Job 析构释放了输出槽位；保留的输入 Slot 副本仍使输入槽位处于占用状态。
        EXPECT_EQ(slot_pool.stats().in_use, 1U);
        EXPECT_EQ(input_copy.id(), input_id);
        input_copy.release();
        EXPECT_EQ(slot_pool.stats().in_use, 0U);
    }

} // namespace
