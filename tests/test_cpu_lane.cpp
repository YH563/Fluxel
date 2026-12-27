#include <gtest/gtest.h>

#include "backend_cpu/backend_cpu.hpp"
#include "execution/execution.hpp"

#include <array>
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
    using fluxel::memory::ByteSpan;

    class RecordingSink final : public CompletionSink
    {
    public:
        void notify(Completion* completion) noexcept override
        {
            std::lock_guard<std::mutex> lock(mutex_);
            completions_.push_back(completion);
            cv_.notify_all();
        }

        bool wait_for(std::size_t count, std::chrono::milliseconds timeout)
        {
            std::unique_lock<std::mutex> lock(mutex_);
            return cv_.wait_for(lock, timeout,
                                [this, count] { return completions_.size() >= count; });
        }

        std::size_t count() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return completions_.size();
        }

    private:
        mutable std::mutex mutex_;
        std::condition_variable cv_;
        std::vector<Completion*> completions_;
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

    struct WriteContext
    {
        int value = 0;
        JobKey seen_key{};
        JobId seen_id{};
        bool saw_workspace = false;
    };

    TaskResult write_task(const TaskCall& call, void* raw_context)
    {
        auto* context = static_cast<WriteContext*>(raw_context);
        context->seen_key = call.key;
        context->seen_id = call.id;
        if (call.outputs.size() != 1 || call.outputs[0].size() < sizeof(int)) {
            return TaskResult::fail("bad output view");
        }
        std::memcpy(call.outputs[0].data(), &context->value, sizeof(int));
        if (!call.workspace.empty()) {
            call.workspace[0] = std::byte{0x2A};
            context->saw_workspace = true;
        }
        return TaskResult::ok();
    }

    TaskResult throwing_task(const TaskCall&, void*) { throw std::runtime_error("boom"); }

    TaskResult failing_task(const TaskCall&, void*) { return TaskResult::fail("ret fail"); }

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

    TaskResult gated_task(const TaskCall&, void* raw_context)
    {
        Gate& gate = *static_cast<GateContext*>(raw_context)->gate;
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

    TEST(CpuLaneTest, RunsSyncTaskWithViewsAndReportsCompletion)
    {
        RecordingSink sink;
        CpuLane lane(LaneId{3}, 1, sink);
        EXPECT_EQ(lane.id(), 3U);
        EXPECT_EQ(lane.capability(), LaneCapability::Cpu);
        EXPECT_EQ(lane.execution_concurrency(), 1U);
        EXPECT_EQ(lane.admission_capacity(), 1U);
        EXPECT_TRUE(lane.supports_mode(ExecutionMode::Sync));
        EXPECT_FALSE(lane.supports_mode(ExecutionMode::AsyncSubmit));

        WriteContext context;
        context.value = 1234;
        TaskDescriptor descriptor{&write_task, &context, ExecutionMode::Sync};
        Completion completion;
        std::array<std::byte, sizeof(int)> output_bytes{};
        std::array<ByteSpan, 1> outputs{ByteSpan(output_bytes)};
        std::array<std::byte, 1> workspace_storage{};

        WorkItem work;
        work.task = &descriptor;
        work.outputs = outputs;
        work.workspace = ByteSpan(workspace_storage);
        work.key = JobKey{42};
        work.id = JobId{9};
        work.node_id = 5;
        work.completion = &completion;
        ASSERT_TRUE(lane.try_submit(std::move(work)));
        ASSERT_TRUE(sink.wait_for(1, std::chrono::milliseconds(2000)));

        EXPECT_TRUE(completion.fired());
        EXPECT_EQ(completion.result().status, CompletionStatus::Success);
        EXPECT_TRUE(completion.result().error.empty());
        EXPECT_NE(completion.result().started, std::chrono::steady_clock::time_point{});
        EXPECT_GE(completion.result().completed, completion.result().started);

        int written = 0;
        std::memcpy(&written, output_bytes.data(), sizeof(int));
        EXPECT_EQ(written, 1234);
        EXPECT_EQ(context.seen_key, JobKey{42});
        EXPECT_EQ(context.seen_id, JobId{9});
        EXPECT_TRUE(context.saw_workspace);
        EXPECT_EQ(workspace_storage[0], std::byte{0x2A});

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
        Completion first;
        Completion second;

        WorkItem first_work;
        first_work.task = &throw_descriptor;
        first_work.completion = &first;
        WorkItem second_work;
        second_work.task = &fail_descriptor;
        second_work.completion = &second;

        ASSERT_TRUE(lane.try_submit(std::move(first_work)));
        ASSERT_TRUE(lane.try_submit(std::move(second_work)));
        ASSERT_TRUE(sink.wait_for(2, std::chrono::milliseconds(2000)));
        ASSERT_TRUE(first.fired());
        ASSERT_TRUE(second.fired());

        EXPECT_EQ(first.result().status, CompletionStatus::Failed);
        EXPECT_EQ(first.result().error, "boom");
        EXPECT_EQ(second.result().status, CompletionStatus::Failed);
        EXPECT_EQ(second.result().error, "ret fail");
        EXPECT_NE(first.result().started, std::chrono::steady_clock::time_point{});
        EXPECT_NE(second.result().started, std::chrono::steady_clock::time_point{});
        EXPECT_GE(first.result().completed, first.result().started);
        EXPECT_GE(second.result().completed, second.result().started);

        lane.close();
        lane.drain();
        EXPECT_EQ(sink.count(), 2U);
    }

    TEST(CpuLaneTest, RejectsMismatchedModeAndUnfiredDependencies)
    {
        RecordingSink sink;
        CpuLane lane(LaneId{1}, 1, sink);

        TaskDescriptor async_descriptor{&failing_task, nullptr, ExecutionMode::AsyncSubmit};
        Completion async_completion;
        WorkItem async_work;
        async_work.task = &async_descriptor;
        async_work.completion = &async_completion;
        EXPECT_FALSE(lane.try_submit(std::move(async_work)));
        EXPECT_FALSE(async_completion.fired());

        WorkItem empty_work;
        EXPECT_FALSE(lane.try_submit(std::move(empty_work)));

        TaskDescriptor sync_descriptor{&failing_task, nullptr, ExecutionMode::Sync};
        Completion dependency;
        Completion completion;
        const Completion* const dependencies[] = {&dependency};
        WorkItem work;
        work.task = &sync_descriptor;
        work.completion = &completion;
        work.dependencies = dependencies;
        EXPECT_FALSE(lane.try_submit(std::move(work)));
        EXPECT_FALSE(completion.fired());

        CompletionResult dependency_result;
        dependency_result.status = CompletionStatus::Success;
        ASSERT_TRUE(dependency.fire(std::move(dependency_result)));
        ASSERT_TRUE(lane.try_submit(std::move(work)));
        ASSERT_TRUE(sink.wait_for(1, std::chrono::milliseconds(2000)));
        EXPECT_TRUE(completion.fired());
        EXPECT_EQ(completion.result().status, CompletionStatus::Failed);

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
        Completion first;
        Completion second;
        Completion third;
        WorkItem first_work;
        first_work.task = &descriptor;
        first_work.completion = &first;
        WorkItem second_work;
        second_work.task = &descriptor;
        second_work.completion = &second;
        WorkItem third_work;
        third_work.task = &descriptor;
        third_work.completion = &third;

        ASSERT_TRUE(lane.try_submit(std::move(first_work)));
        ASSERT_TRUE(lane.try_submit(std::move(second_work)));
        EXPECT_FALSE(lane.try_submit(std::move(third_work)));
        EXPECT_FALSE(third.fired());

        ASSERT_TRUE(wait_until([&gate] { return gate.active.load() == 2; }));
        EXPECT_EQ(gate.max_active.load(), 2);
        EXPECT_FALSE(lane.try_submit(std::move(third_work)));

        open_gate(gate);
        ASSERT_TRUE(sink.wait_for(2, std::chrono::milliseconds(2000)));
        EXPECT_TRUE(first.fired());
        EXPECT_TRUE(second.fired());
        EXPECT_EQ(first.result().status, CompletionStatus::Success);
        EXPECT_EQ(second.result().status, CompletionStatus::Success);
        EXPECT_EQ(gate.finished.load(), 2);

        lane.drain(); // 确保在飞计数归零后再提交第三个。
        ASSERT_TRUE(lane.try_submit(std::move(third_work)));
        ASSERT_TRUE(sink.wait_for(3, std::chrono::milliseconds(2000)));
        EXPECT_TRUE(third.fired());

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
        Completion first;
        Completion second;
        Completion third;
        WorkItem first_work;
        first_work.task = &descriptor;
        first_work.completion = &first;
        WorkItem second_work;
        second_work.task = &descriptor;
        second_work.completion = &second;
        WorkItem third_work;
        third_work.task = &descriptor;
        third_work.completion = &third;

        ASSERT_TRUE(lane.try_submit(std::move(first_work)));
        ASSERT_TRUE(lane.try_submit(std::move(second_work)));
        lane.close();
        EXPECT_FALSE(lane.try_submit(std::move(third_work)));

        open_gate(gate);
        lane.drain();
        EXPECT_TRUE(first.fired());
        EXPECT_TRUE(second.fired());
        EXPECT_FALSE(third.fired());
        EXPECT_EQ(sink.count(), 2U);
    }

} // namespace
