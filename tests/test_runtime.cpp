#include <gtest/gtest.h>

#include "backend_cpu/backend_cpu.hpp"
#include "buffer/buffer.hpp"
#include "execution/execution.hpp"
#include "graph/graph.hpp"
#include "runtime/runtime.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

namespace {

    using namespace fluxel::execution;
    using fluxel::buffer::LayoutRegionSpec;
    using fluxel::buffer::Slot;
    using fluxel::buffer::SlotPool;
    using fluxel::memory::HostMemoryPool;
    using fluxel::memory::Layout;
    using namespace fluxel::graph;

    struct Frame
    {
        std::int32_t value = 0;
    };

    struct AddNode
    {
        std::int32_t delta = 0;

        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = in.get<0>().value + delta;
            return TaskResult::ok();
        }
    };

    struct SlowAddNode
    {
        std::int32_t delta = 0;
        int delay_ms = 0;

        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            if (delay_ms > 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
            }
            out.get<0>().value = in.get<0>().value + delta;
            return TaskResult::ok();
        }
    };

    struct CollectState
    {
        std::mutex mutex;
        std::vector<std::int32_t> values;
    };

    struct CollectNode
    {
        std::shared_ptr<CollectState> state;

        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<>;

        TaskResult run(const Inputs& in, Outputs&)
        {
            std::lock_guard<std::mutex> lock(state->mutex);
            state->values.push_back(in.get<0>().value);
            return TaskResult::ok();
        }
    };

    struct JoinNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame>, In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = in.get<0>().value + in.get<1>().value;
            return TaskResult::ok();
        }
    };

    struct ControlBranchNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>, Out<Control>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>() = in.get<0>();
            (void)out.get<1>();
            return TaskResult::ok();
        }
    };

    struct ControlJoinNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame>, In<Control>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            (void)in.get<1>();
            out.get<0>().value = in.get<0>().value + 100;
            return TaskResult::ok();
        }
    };

    struct FailingNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs&, Outputs&) { return TaskResult::fail("boom"); }
    };

    struct GateState
    {
        std::mutex mutex;
        std::condition_variable cv;
        int active = 0;
        int max_active = 0;
        int started = 0;
        bool released = false;
        std::vector<std::int32_t> values;

        void wait_started(int count)
        {
            std::unique_lock<std::mutex> lock(mutex);
            cv.wait(lock, [this, count] { return started >= count; });
        }

        void release()
        {
            {
                std::lock_guard<std::mutex> lock(mutex);
                released = true;
            }
            cv.notify_all();
        }
    };

    struct GateNode
    {
        std::shared_ptr<GateState> state;

        using Inputs = fluxel::graph::Inputs<In<Frame, 1>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            {
                std::unique_lock<std::mutex> lock(state->mutex);
                ++state->active;
                state->max_active = std::max(state->max_active, state->active);
                ++state->started;
                state->values.push_back(in.get<0>().value);
                state->cv.notify_all();
                state->cv.wait(lock, [this] { return state->released; });
                --state->active;
            }
            out.get<0>() = in.get<0>();
            return TaskResult::ok();
        }
    };

    std::vector<LayoutRegionSpec> make_regions(std::size_t frame_capacity,
                                               std::size_t control_capacity = 0)
    {
        std::vector<LayoutRegionSpec> regions;
        regions.push_back(LayoutRegionSpec{fluxel::memory::layout_of<Frame>(), frame_capacity});
        if (control_capacity != 0) {
            regions.push_back(LayoutRegionSpec{Layout{}, control_capacity});
        }
        return regions;
    }

    struct Harness
    {
        HostMemoryPool memory;
        SlotPool slots;
        JobPool jobs;
        fluxel::runtime::SchedulerInbox inbox;
        fluxel::backend_cpu::CpuLane lane;
        fluxel::runtime::Scheduler scheduler;

        Harness(const Graph& graph, std::vector<LayoutRegionSpec> regions,
                std::size_t source_capacity, std::size_t job_capacity, std::size_t workers = 2)
            : memory(), slots(memory, std::move(regions)), jobs(job_capacity),
              inbox(job_capacity, source_capacity), lane(0, workers, inbox),
              scheduler(graph, slots, jobs, lane, inbox)
        {
        }

        ~Harness() { scheduler.stop(); }

        bool submit(Frame frame)
        {
            Slot slot = scheduler.acquire_source_slot();
            if (!slot.valid()) {
                return false;
            }
            fluxel::memory::as_typed<Frame>(slot.bytes())[0] = frame;
            return scheduler.commit_source(std::move(slot));
        }

        void expect_clean_after_stop()
        {
            scheduler.stop();
            EXPECT_EQ(jobs.stats().in_use, 0u);
            EXPECT_EQ(slots.stats().in_use, 0u);
        }
    };

    std::vector<std::int32_t> values_of(const std::shared_ptr<CollectState>& state)
    {
        std::lock_guard<std::mutex> lock(state->mutex);
        return state->values;
    }

    TEST(RuntimeSchedulerTest, RunsChainInOrder)
    {
        Graph graph;
        auto src = graph.source<Frame>();
        auto n0 = graph.add_node(AddNode{1});
        auto n1 = graph.add_node(AddNode{2});
        auto state = std::make_shared<CollectState>();
        auto sink = graph.add_node(CollectNode{state});
        graph.connect(src, n0.in<0>());
        graph.connect(n0.out<0>(), n1.in<0>());
        graph.connect(n1.out<0>(), sink.in<0>());
        graph.build();

        Harness h(graph, make_regions(8), 8, 8);
        ASSERT_TRUE(h.submit(Frame{1}));
        h.scheduler.run_until_idle();
        ASSERT_TRUE(h.submit(Frame{2}));
        h.scheduler.run_until_idle();
        ASSERT_TRUE(h.submit(Frame{3}));
        h.scheduler.run_until_idle();

        EXPECT_EQ(values_of(state), (std::vector<std::int32_t>{4, 5, 6}));
        h.expect_clean_after_stop();
    }

    TEST(RuntimeSchedulerTest, FaninMatchesSameKeyAndPreservesOrder)
    {
        Graph graph;
        auto src = graph.source<Frame>();
        auto fast = graph.add_node(AddNode{20});
        auto slow = graph.add_node(SlowAddNode{10, 2});
        auto join = graph.add_node(JoinNode{});
        auto state = std::make_shared<CollectState>();
        auto sink = graph.add_node(CollectNode{state});
        graph.connect(src, slow.in<0>());
        graph.connect(src, fast.in<0>());
        graph.connect(slow.out<0>(), join.in<0>());
        graph.connect(fast.out<0>(), join.in<1>());
        graph.connect(join.out<0>(), sink.in<0>());
        graph.build();

        Harness h(graph, make_regions(8), 8, 8);
        ASSERT_TRUE(h.submit(Frame{1}));
        ASSERT_TRUE(h.submit(Frame{2}));
        h.scheduler.run_until_idle();

        EXPECT_EQ(values_of(state), (std::vector<std::int32_t>{32, 34}));
        h.expect_clean_after_stop();
    }

    TEST(RuntimeSchedulerTest, FanoutSharesSingleOutputSlot)
    {
        Graph graph;
        auto src = graph.source<Frame>();
        auto split = graph.add_node(AddNode{5});
        constexpr int fanout = 500;
        std::vector<std::shared_ptr<CollectState>> states;
        states.reserve(fanout);
        std::vector<NodeHandle<CollectNode>> sinks;
        sinks.reserve(fanout);
        for (int i = 0; i < fanout; ++i) {
            states.push_back(std::make_shared<CollectState>());
            sinks.push_back(graph.add_node(CollectNode{states.back()}));
        }
        graph.connect(src, split.in<0>());
        for (int i = 0; i < fanout; ++i) {
            graph.connect(split.out<0>(), sinks[static_cast<std::size_t>(i)].in<0>());
        }
        graph.build();

        Harness h(graph, make_regions(4), 4, 16, 4);
        ASSERT_TRUE(h.submit(Frame{7}));
        h.scheduler.run_until_idle();

        for (int i = 0; i < fanout; ++i) {
            EXPECT_EQ(values_of(states[static_cast<std::size_t>(i)]),
                      (std::vector<std::int32_t>{12}));
        }
        EXPECT_LE(h.slots.stats().peak_in_use, 2u);
        h.expect_clean_after_stop();
    }

    TEST(RuntimeSchedulerTest, ControlPortParticipatesInFlow)
    {
        Graph graph;
        auto src = graph.source<Frame>();
        auto branch = graph.add_node(ControlBranchNode{});
        auto join = graph.add_node(ControlJoinNode{});
        auto state = std::make_shared<CollectState>();
        auto sink = graph.add_node(CollectNode{state});
        graph.connect(src, branch.in<0>());
        graph.connect(branch.out<0>(), join.in<0>());
        graph.connect(branch.out<1>(), join.in<1>());
        graph.connect(join.out<0>(), sink.in<0>());
        graph.build();

        Harness h(graph, make_regions(8, 4), 8, 8);
        ASSERT_TRUE(h.submit(Frame{9}));
        h.scheduler.run_until_idle();

        EXPECT_EQ(values_of(state), (std::vector<std::int32_t>{109}));
        h.expect_clean_after_stop();
    }

    TEST(RuntimeSchedulerTest, BusyNodeKeepsQueueHeadOutOfSlotsAndPreservesOrder)
    {
        Graph graph;
        auto src = graph.source<Frame>();
        auto gate_state = std::make_shared<GateState>();
        auto gate = graph.add_node(GateNode{gate_state});
        graph.connect(src, gate.in<0>());
        graph.build();

        Harness h(graph, make_regions(8), 8, 8, 2);
        ASSERT_TRUE(h.submit(Frame{10}));
        ASSERT_TRUE(h.submit(Frame{20}));
        ASSERT_TRUE(h.submit(Frame{30}));
        h.scheduler.pump();
        gate_state->wait_started(1);

        {
            std::lock_guard<std::mutex> lock(gate_state->mutex);
            EXPECT_EQ(gate_state->max_active, 1);
            EXPECT_EQ(gate_state->values, (std::vector<std::int32_t>{10}));
        }
        gate_state->release();
        h.scheduler.run_until_idle();

        {
            std::lock_guard<std::mutex> lock(gate_state->mutex);
            EXPECT_EQ(gate_state->max_active, 1);
            EXPECT_EQ(gate_state->values, (std::vector<std::int32_t>{10, 20, 30}));
        }
        h.expect_clean_after_stop();
    }

    TEST(RuntimeSchedulerTest, JobPoolExhaustionRetriesWithoutDroppingKeys)
    {
        Graph graph;
        auto src = graph.source<Frame>();
        constexpr int branches = 4;
        std::vector<std::shared_ptr<CollectState>> states;
        states.reserve(branches);
        std::vector<NodeHandle<AddNode>> adds;
        std::vector<NodeHandle<CollectNode>> sinks;
        for (int i = 0; i < branches; ++i) {
            states.push_back(std::make_shared<CollectState>());
            adds.push_back(graph.add_node(AddNode{static_cast<std::int32_t>(i + 1)}));
            sinks.push_back(graph.add_node(CollectNode{states.back()}));
        }
        for (int i = 0; i < branches; ++i) {
            graph.connect(src, adds[static_cast<std::size_t>(i)].in<0>());
            graph.connect(adds[static_cast<std::size_t>(i)].out<0>(),
                          sinks[static_cast<std::size_t>(i)].in<0>());
        }
        graph.build();

        Harness h(graph, make_regions(8), 8, 2, 2);
        ASSERT_TRUE(h.submit(Frame{10}));
        h.scheduler.run_until_idle();

        for (int i = 0; i < branches; ++i) {
            EXPECT_EQ(values_of(states[static_cast<std::size_t>(i)]),
                      (std::vector<std::int32_t>{11 + i}));
        }
        h.expect_clean_after_stop();
    }

    TEST(RuntimeSchedulerTest, FailureStopsSourceAndReleasesResources)
    {
        Graph graph;
        auto src = graph.source<Frame>();
        auto fail = graph.add_node(FailingNode{});
        graph.connect(src, fail.in<0>());
        graph.build();

        Harness h(graph, make_regions(8), 8, 4);
        ASSERT_TRUE(h.submit(Frame{1}));
        h.scheduler.run_until_idle();

        EXPECT_EQ(h.jobs.stats().in_use, 0u);
        EXPECT_EQ(h.slots.stats().in_use, 0u);
        EXPECT_FALSE(h.scheduler.acquire_source_slot().valid());
        EXPECT_FALSE(h.scheduler.commit_source(Slot{}));
        h.expect_clean_after_stop();
    }

    TEST(RuntimeSchedulerTest, StopDrainsRunningJobAndReleasesResources)
    {
        Graph graph;
        auto src = graph.source<Frame>();
        auto gate_state = std::make_shared<GateState>();
        auto gate = graph.add_node(GateNode{gate_state});
        graph.connect(src, gate.in<0>());
        graph.build();

        Harness h(graph, make_regions(8), 8, 4);
        ASSERT_TRUE(h.submit(Frame{5}));
        h.scheduler.pump();
        gate_state->wait_started(1);

        std::thread releaser([gate_state] {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            gate_state->release();
        });
        h.scheduler.stop();
        releaser.join();
        h.scheduler.stop();

        EXPECT_EQ(h.jobs.stats().in_use, 0u);
        EXPECT_EQ(h.slots.stats().in_use, 0u);
        EXPECT_FALSE(h.scheduler.acquire_source_slot().valid());
    }

} // namespace
