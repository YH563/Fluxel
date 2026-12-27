#include <gtest/gtest.h>

#include "backend_cpu/backend_cpu.hpp"
#include "buffer/buffer.hpp"
#include "execution/execution.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstring>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace {

    using fluxel::backend_cpu::CpuLane;
    using namespace fluxel::execution;
    using fluxel::buffer::Slot;
    using fluxel::buffer::SlotClassId;
    using fluxel::buffer::SlotClassSpec;
    using fluxel::buffer::SlotPool;
    using fluxel::memory::BufferSpec;
    using fluxel::memory::HostMemoryPool;
    using fluxel::memory::MemoryLocation;
    using fluxel::memory::SlotLayout;

    class RecordingSink final : public CompletionSink
    {
    public:
        void notify(Job* job) noexcept override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            jobs_.push_back(job);
            cv_.notify_all();
        }

        bool wait_for(std::size_t count, std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(mutex_);
            return cv_.wait_for(lock, timeout, [this, count] { return jobs_.size() >= count; });
        }

        std::size_t count() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return jobs_.size();
        }

    private:
        mutable std::mutex mutex_;
        std::condition_variable cv_;
        std::vector<Job*> jobs_;
    };

    template <typename Predicate>
    bool wait_until(Predicate predicate,
                    std::chrono::milliseconds timeout = std::chrono::milliseconds(2000))
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!predicate()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    }

    SlotLayout make_host_layout(std::size_t bytes, std::size_t alignment = 16)
    {
        return SlotLayout({BufferSpec{"data", bytes, alignment, MemoryLocation::Host}});
    }

    class CpuLaneTestFixture : public ::testing::Test
    {
    protected:
        HostMemoryPool memory_pool;
        SlotLayout layout = make_host_layout(64);
        SlotPool slot_pool{memory_pool, std::vector<SlotClassSpec>{SlotClassSpec{layout, 16}}};
        SlotClassId class_id = *slot_pool.find_class(layout);

        Slot acquire() { return slot_pool.try_acquire(class_id); }
    };

    struct WriteState
    {
        int value = 0;
        JobKey seen_key{};
        JobId seen_id{};
        bool saw_input = false;
    };

    TaskResult write_task(Job& job, void* raw_state)
    {
        auto* state = static_cast<WriteState*>(raw_state);
        state->seen_key = job.key();
        state->seen_id = job.id();
        if (job.inputs().size() != 1 || job.outputs().size() != 1) {
            return TaskResult::fail("bad port count");
        }
        if (job.inputs()[0].slot.bytes().empty()) {
            return TaskResult::fail("bad input view");
        }
        state->saw_input = true;
        auto output = job.outputs()[0].slot.bytes();
        if (output.size() < sizeof(int)) {
            return TaskResult::fail("bad output view");
        }
        std::memcpy(output.data(), &state->value, sizeof(int));
        return TaskResult::ok();
    }

    TaskResult throwing_task(Job&, void*) { throw std::runtime_error("boom"); }

    TaskResult failing_task(Job&, void*) { return TaskResult::fail("ret fail"); }

    struct Gate
    {
        std::mutex mutex;
        std::condition_variable cv;
        bool open = false;
        std::atomic<int> active{0};
        std::atomic<int> max_active{0};
        std::atomic<int> finished{0};
    };

    void open_gate(Gate& gate)
    {
        {
            std::lock_guard<std::mutex> lock(gate.mutex);
            gate.open = true;
        }
        gate.cv.notify_all();
    }

    struct GateContext
    {
        Gate* gate = nullptr;
    };

    TaskResult gated_task(Job&, void* raw_state)
    {
        Gate& gate = *static_cast<GateContext*>(raw_state)->gate;
        const int current = gate.active.fetch_add(1) + 1;
        int previous = gate.max_active.load();
        while (current > previous && !gate.max_active.compare_exchange_weak(previous, current)) {
        }
        {
            std::unique_lock<std::mutex> lock(gate.mutex);
            gate.cv.wait(lock, [&gate] { return gate.open; });
        }
        gate.active.fetch_sub(1);
        gate.finished.fetch_add(1);
        return TaskResult::ok();
    }

    TEST_F(CpuLaneTestFixture, RunsSyncTaskAndReportsCompletion)
    {
        RecordingSink sink;
        CpuLane lane(LaneId{3}, 1, sink);
        EXPECT_EQ(lane.id(), 3U);
        EXPECT_EQ(lane.capability(), LaneCapability::Cpu);
        EXPECT_EQ(lane.execution_concurrency(), 1U);
        EXPECT_EQ(lane.admission_capacity(), 1U);
        EXPECT_TRUE(lane.supports_mode(ExecutionMode::Sync));
        EXPECT_FALSE(lane.supports_mode(ExecutionMode::AsyncSubmit));

        WriteState state;
        state.value = 1234;
        TaskDescriptor descriptor{&write_task, &state, ExecutionMode::Sync};
        Slot input = acquire();
        Slot output = acquire();
        ASSERT_TRUE(input.valid());
        ASSERT_TRUE(output.valid());
        Job job(JobId{9}, JobKey{42}, &descriptor, 5,
                std::vector<JobPortBinding>{{0, std::move(input)}},
                std::vector<JobPortBinding>{{0, std::move(output)}});

        ASSERT_TRUE(lane.try_submit(&job));
        ASSERT_TRUE(sink.wait_for(1, std::chrono::milliseconds(2000)));

        ASSERT_TRUE(job.completion().fired());
        EXPECT_EQ(job.completion().result().status, CompletionStatus::Success);
        EXPECT_TRUE(job.completion().result().error.empty());
        EXPECT_NE(job.completion().result().started, std::chrono::steady_clock::time_point{});
        EXPECT_GE(job.completion().result().completed, job.completion().result().started);

        int written = 0;
        auto output_bytes = job.output(0)->slot.bytes();
        ASSERT_GE(output_bytes.size(), sizeof(int));
        std::memcpy(&written, output_bytes.data(), sizeof(int));
        EXPECT_EQ(written, 1234);
        EXPECT_EQ(state.seen_key, JobKey{42});
        EXPECT_EQ(state.seen_id, JobId{9});
        EXPECT_TRUE(state.saw_input);

        lane.close();
        lane.drain();
        EXPECT_EQ(sink.count(), 1U);
    }

    TEST(CpuLaneTest, ReportsThrownAndReturnedFailures)
    {
        RecordingSink sink;
        CpuLane lane(LaneId{1}, 2, sink);
        TaskDescriptor throw_descriptor{&throwing_task, nullptr, ExecutionMode::Sync};
        TaskDescriptor fail_descriptor{&failing_task, nullptr, ExecutionMode::Sync};
        Job first(JobId{1}, JobKey{1}, &throw_descriptor, 0, {}, {});
        Job second(JobId{2}, JobKey{2}, &fail_descriptor, 0, {}, {});

        ASSERT_TRUE(lane.try_submit(&first));
        ASSERT_TRUE(lane.try_submit(&second));
        ASSERT_TRUE(sink.wait_for(2, std::chrono::milliseconds(2000)));
        ASSERT_TRUE(first.completion().fired());
        ASSERT_TRUE(second.completion().fired());

        EXPECT_EQ(first.completion().result().status, CompletionStatus::Failed);
        EXPECT_EQ(first.completion().result().error, "boom");
        EXPECT_EQ(second.completion().result().status, CompletionStatus::Failed);
        EXPECT_EQ(second.completion().result().error, "ret fail");
        EXPECT_NE(first.completion().result().started, std::chrono::steady_clock::time_point{});
        EXPECT_NE(second.completion().result().started, std::chrono::steady_clock::time_point{});
        EXPECT_GE(first.completion().result().completed, first.completion().result().started);
        EXPECT_GE(second.completion().result().completed, second.completion().result().started);

        lane.close();
        lane.drain();
        EXPECT_EQ(sink.count(), 2U);
    }

    TEST(CpuLaneTest, RejectsNullAndMismatchedMode)
    {
        RecordingSink sink;
        CpuLane lane(LaneId{1}, 1, sink);

        EXPECT_FALSE(lane.try_submit(nullptr));

        TaskDescriptor async_descriptor{&failing_task, nullptr, ExecutionMode::AsyncSubmit};
        Job async_job(JobId{1}, JobKey{1}, &async_descriptor, 0, {}, {});
        EXPECT_FALSE(lane.try_submit(&async_job));
        EXPECT_FALSE(async_job.completion().fired());

        TaskDescriptor sync_descriptor{&failing_task, nullptr, ExecutionMode::Sync};
        Job sync_job(JobId{2}, JobKey{2}, &sync_descriptor, 0, {}, {});
        ASSERT_TRUE(lane.try_submit(&sync_job));
        ASSERT_TRUE(sink.wait_for(1, std::chrono::milliseconds(2000)));
        EXPECT_TRUE(sync_job.completion().fired());
        EXPECT_EQ(sync_job.completion().result().status, CompletionStatus::Failed);

        lane.close();
        lane.drain();
    }

    TEST(CpuLaneTest, EnforcesAdmissionAndConcurrencyLimit)
    {
        RecordingSink sink;
        CpuLane lane(LaneId{2}, 2, sink);
        EXPECT_EQ(lane.execution_concurrency(), 2U);
        EXPECT_EQ(lane.admission_capacity(), 2U);

        Gate gate;
        GateContext gate_context{&gate};
        TaskDescriptor descriptor{&gated_task, &gate_context, ExecutionMode::Sync};
        Job first(JobId{1}, JobKey{1}, &descriptor, 0, {}, {});
        Job second(JobId{2}, JobKey{2}, &descriptor, 0, {}, {});
        Job third(JobId{3}, JobKey{3}, &descriptor, 0, {}, {});

        ASSERT_TRUE(lane.try_submit(&first));
        ASSERT_TRUE(lane.try_submit(&second));
        EXPECT_FALSE(lane.try_submit(&third));
        EXPECT_FALSE(third.completion().fired());

        ASSERT_TRUE(wait_until([&gate] { return gate.active.load() == 2; }));
        EXPECT_EQ(gate.max_active.load(), 2);
        EXPECT_FALSE(lane.try_submit(&third));

        open_gate(gate);
        ASSERT_TRUE(sink.wait_for(2, std::chrono::milliseconds(2000)));
        EXPECT_TRUE(first.completion().fired());
        EXPECT_TRUE(second.completion().fired());
        EXPECT_EQ(first.completion().result().status, CompletionStatus::Success);
        EXPECT_EQ(second.completion().result().status, CompletionStatus::Success);
        EXPECT_EQ(gate.finished.load(), 2);

        lane.drain(); // 确保在飞计数归零后再提交第三个。
        // Ensure the in-flight count returns to zero before submitting the third job.
        ASSERT_TRUE(lane.try_submit(&third));
        ASSERT_TRUE(sink.wait_for(3, std::chrono::milliseconds(2000)));
        EXPECT_TRUE(third.completion().fired());

        lane.close();
        lane.drain();
        EXPECT_EQ(sink.count(), 3U);
    }

    TEST(CpuLaneTest, CloseRejectsSubmissionsAndDrainWaitsForAccepted)
    {
        RecordingSink sink;
        CpuLane lane(LaneId{4}, 2, sink);
        Gate gate;
        GateContext gate_context{&gate};
        TaskDescriptor descriptor{&gated_task, &gate_context, ExecutionMode::Sync};
        Job first(JobId{1}, JobKey{1}, &descriptor, 0, {}, {});
        Job second(JobId{2}, JobKey{2}, &descriptor, 0, {}, {});
        Job third(JobId{3}, JobKey{3}, &descriptor, 0, {}, {});

        ASSERT_TRUE(lane.try_submit(&first));
        ASSERT_TRUE(lane.try_submit(&second));
        lane.close();
        EXPECT_FALSE(lane.try_submit(&third));

        open_gate(gate);
        lane.drain();
        EXPECT_TRUE(first.completion().fired());
        EXPECT_TRUE(second.completion().fired());
        EXPECT_FALSE(third.completion().fired());
        EXPECT_EQ(sink.count(), 2U);
    }

} // namespace
