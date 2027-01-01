#include <gtest/gtest.h>

#include "execution/execution.hpp"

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

    TaskResult noop_task(Job&, void*) { return TaskResult::ok(); }

    const TaskDescriptor kNoopTask{&noop_task, nullptr, ExecutionMode::Sync};

    Layout make_host_layout(std::size_t bytes, std::size_t alignment = 16)
    {
        return Layout{bytes, alignment, MemoryLocation::Host};
    }

    /// 测试夹具：host 内存池、SlotPool 与槽位获取。 Fixture: host pool, SlotPool, slot helper.
    class JobTestFixture : public ::testing::Test
    {
    protected:
        HostMemoryPool memory_pool;
        Layout layout = make_host_layout(64);
        SlotPool slot_pool{memory_pool, std::vector<LayoutRegionSpec>{LayoutRegionSpec{layout, 8}}};
        LayoutId class_id = *slot_pool.find_layout(layout); ///< 测试 class。 Test class.

        /// 从测试 class 获取槽位。 Acquires a slot from the test class.
        Slot acquire() { return slot_pool.try_acquire(class_id); }
    };

    TEST_F(JobTestFixture, ExposesBindingsAndInitialState)
    {
        Slot in0 = acquire();
        Slot in1 = acquire();
        Slot out0 = acquire();
        Slot out1 = acquire();
        ASSERT_TRUE(in0.valid());
        ASSERT_TRUE(in1.valid());
        ASSERT_TRUE(out0.valid());
        ASSERT_TRUE(out1.valid());

        const SlotId in0_id = in0.id();
        const SlotId in1_id = in1.id();
        const SlotId out0_id = out0.id();
        const SlotId out1_id = out1.id();
        const auto created_at = std::chrono::steady_clock::now();

        std::vector<JobPortBinding> inputs{{0, in0}, {1, in1}};
        std::vector<JobPortBinding> outputs{{0, out0}, {1, out1}};
        Job job(JobId{7}, &kNoopTask, 3, std::move(inputs), std::move(outputs),
                created_at);

        EXPECT_EQ(job.id(), JobId{7});
        EXPECT_TRUE(job.id().valid());
        EXPECT_EQ(job.task(), &kNoopTask);
        EXPECT_EQ(job.node_id(), 3U);
        EXPECT_EQ(job.state(), JobState::Ready);
        EXPECT_FALSE(is_terminal(job.state()));
        EXPECT_TRUE(job.error().empty());
        EXPECT_FALSE(job.completion().fired());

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

        EXPECT_EQ(job.timing().created, created_at);
        EXPECT_EQ(job.timing().dispatched, std::chrono::steady_clock::time_point{});
        EXPECT_EQ(job.timing().started, std::chrono::steady_clock::time_point{});
        EXPECT_EQ(job.timing().finished, std::chrono::steady_clock::time_point{});
    }

    TEST(JobTest, AllowsEmptyBindings)
    {
        Job job(JobId{1}, &kNoopTask, 0, {}, {});

        EXPECT_EQ(job.state(), JobState::Ready);
        EXPECT_TRUE(job.inputs().empty());
        EXPECT_TRUE(job.outputs().empty());
        EXPECT_EQ(job.input(0), nullptr);
        EXPECT_EQ(job.output(0), nullptr);
    }

    TEST(JobTest, AcceptsSlotsFromDifferentClasses)
    {
        HostMemoryPool memory_pool;
        Layout input_layout = make_host_layout(32, 8);
        Layout output_layout = make_host_layout(64, 32);
        SlotPool slot_pool(memory_pool,
                           std::vector<LayoutRegionSpec>{LayoutRegionSpec{input_layout, 2},
                                                      LayoutRegionSpec{output_layout, 2}});
        const LayoutId input_class = *slot_pool.find_layout(input_layout);
        const LayoutId output_class = *slot_pool.find_layout(output_layout);

        Slot in = slot_pool.try_acquire(input_class);
        Slot out = slot_pool.try_acquire(output_class);
        ASSERT_TRUE(in.valid());
        ASSERT_TRUE(out.valid());

        Job job(JobId{2}, &kNoopTask, 1, std::vector<JobPortBinding>{{0, std::move(in)}},
                std::vector<JobPortBinding>{{0, std::move(out)}});

        ASSERT_TRUE(job.input(0) != nullptr);
        ASSERT_TRUE(job.output(0) != nullptr);
        EXPECT_EQ(job.input(0)->slot.layout_id(), input_class);
        EXPECT_EQ(job.output(0)->slot.layout_id(), output_class);
        EXPECT_EQ(job.input(0)->slot.size(), 32U);
        EXPECT_EQ(job.output(0)->slot.size(), 64U);
    }

    TEST_F(JobTestFixture, RejectsInvalidBindingsAndReleasesSlots)
    {
        // 无效 JobId/任务描述直接拒绝。 Invalid JobId or task rejected at construction.
        EXPECT_THROW(Job(JobId{0}, &kNoopTask, 0, {}, {}), Error);
        EXPECT_THROW(Job(JobId{1}, nullptr, 0, {}, {}), Error);
        const TaskDescriptor empty_task{nullptr, nullptr, ExecutionMode::Sync};
        EXPECT_THROW(Job(JobId{1}, &empty_task, 0, {}, {}), Error);

        // 端口下标须从 0 稠密有序，失败时释放已移入槽位引用。
        // Port indices must be dense from 0; moved slot refs release on failure.
        {
            Slot in = acquire();
            std::vector<JobPortBinding> inputs{{1, std::move(in)}};
            EXPECT_THROW(Job(JobId{1}, &kNoopTask, 0, std::move(inputs), {}), Error);
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);

        {
            Slot out = acquire();
            std::vector<JobPortBinding> outputs{{1, std::move(out)}};
            EXPECT_THROW(Job(JobId{1}, &kNoopTask, 0, {}, std::move(outputs)), Error);
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);

        // 绑定槽位不能为空句柄。 Bound slots must not be empty handles.
        {
            std::vector<JobPortBinding> inputs{{0, Slot{}}};
            EXPECT_THROW(Job(JobId{1}, &kNoopTask, 0, std::move(inputs), {}), Error);
        }

        // 输出槽位不能重复。 Duplicate output slots are rejected.
        {
            Slot out = acquire();
            std::vector<JobPortBinding> outputs{{0, out}, {1, std::move(out)}};
            EXPECT_THROW(Job(JobId{1}, &kNoopTask, 0, {}, std::move(outputs)), Error);
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);

        // 输出与输入重叠被拒绝（v1 禁 in-place）。 Output overlapping input rejected (no in-place).
        {
            Slot shared = acquire();
            std::vector<JobPortBinding> inputs{{0, shared}};
            std::vector<JobPortBinding> outputs{{0, std::move(shared)}};
            EXPECT_THROW(
                Job(JobId{1}, &kNoopTask, 0, std::move(inputs), std::move(outputs)),
                Error);
        }
        EXPECT_EQ(slot_pool.stats().in_use, 0U);

        // 输入槽位可只读共享同一物理槽位。 Input slots may share one physical slot read-only.
        {
            Slot in = acquire();
            std::vector<JobPortBinding> inputs{{0, in}, {1, std::move(in)}};
            Job job(JobId{1}, &kNoopTask, 0, std::move(inputs), {});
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

        Job job(JobId{1}, &kNoopTask, 0, {}, {});
        EXPECT_EQ(job.state(), JobState::Ready);
        EXPECT_FALSE(is_terminal(job.state()));
        EXPECT_THROW(job.mark_completed(t1, t2), Error);
        EXPECT_THROW(job.mark_failed("not running", t1, t2), Error);
        EXPECT_EQ(job.state(), JobState::Ready);

        job.mark_running(t0);
        EXPECT_EQ(job.state(), JobState::Running);
        EXPECT_FALSE(is_terminal(job.state()));
        EXPECT_EQ(job.timing().dispatched, t0);
        EXPECT_THROW(job.mark_running(t0), Error);
        EXPECT_THROW(job.mark_canceled("too late", t0), Error);
        EXPECT_EQ(job.state(), JobState::Running);

        job.mark_completed(t1, t2);
        EXPECT_EQ(job.state(), JobState::Completed);
        EXPECT_TRUE(is_terminal(job.state()));
        EXPECT_EQ(job.timing().started, t1);
        EXPECT_EQ(job.timing().finished, t2);
        EXPECT_TRUE(job.error().empty());
        EXPECT_THROW(job.mark_running(t0), Error);
        EXPECT_THROW(job.mark_completed(t1, t2), Error);
        EXPECT_THROW(job.mark_failed("again", t1, t2), Error);
        EXPECT_THROW(job.mark_canceled("again", t2), Error);
        EXPECT_EQ(job.state(), JobState::Completed);
        EXPECT_EQ(job.timing().started, t1);
        EXPECT_EQ(job.timing().finished, t2);
    }

    TEST(JobTest, RecordsFailureAndCancelDiagnostics)
    {
        const auto t0 = std::chrono::steady_clock::now();
        const auto t1 = t0 + std::chrono::milliseconds(1);
        const auto t2 = t0 + std::chrono::milliseconds(2);
        const auto t3 = t0 + std::chrono::milliseconds(3);

        Job failed(JobId{2}, &kNoopTask, 1, {}, {});
        failed.mark_running(t0);
        failed.mark_failed("inference failed", t1, t2);
        EXPECT_EQ(failed.state(), JobState::Failed);
        EXPECT_TRUE(is_terminal(failed.state()));
        EXPECT_EQ(failed.error(), "inference failed");
        EXPECT_EQ(failed.timing().dispatched, t0);
        EXPECT_EQ(failed.timing().started, t1);
        EXPECT_EQ(failed.timing().finished, t2);
        EXPECT_THROW(failed.mark_completed(t1, t2), Error);
        EXPECT_THROW(failed.mark_failed("again", t1, t2), Error);

        Job canceled(JobId{3}, &kNoopTask, 1, {}, {});
        canceled.mark_canceled("shutdown", t3);
        EXPECT_EQ(canceled.state(), JobState::Canceled);
        EXPECT_TRUE(is_terminal(canceled.state()));
        EXPECT_EQ(canceled.error(), "shutdown");
        EXPECT_EQ(canceled.timing().finished, t3);
        EXPECT_THROW(canceled.mark_running(t0), Error);
        EXPECT_THROW(canceled.mark_canceled("again", t3), Error);
        EXPECT_THROW(canceled.mark_completed(t1, t2), Error);
        EXPECT_THROW(canceled.mark_failed("again", t1, t2), Error);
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

            Job job(JobId{1}, &kNoopTask, 0,
                    std::vector<JobPortBinding>{{0, std::move(in)}},
                    std::vector<JobPortBinding>{{0, std::move(out)}});
            EXPECT_EQ(slot_pool.stats().in_use, 2U);
            ASSERT_TRUE(job.input(0) != nullptr);
            EXPECT_EQ(job.input(0)->slot.id(), input_id);
        }
        // Job 析构释放输出槽位，保留的输入副本仍占用输入槽位。
        // Job destruction releases output; the retained input copy keeps input in use.
        EXPECT_EQ(slot_pool.stats().in_use, 1U);
        EXPECT_EQ(input_copy.id(), input_id);
        input_copy.release();
        EXPECT_EQ(slot_pool.stats().in_use, 0U);
    }

} // namespace
