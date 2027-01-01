#include <gtest/gtest.h>

#include "buffer/buffer.hpp"
#include "execution/execution.hpp"
#include "graph/graph.hpp"

#include <cstdint>
#include <vector>

namespace {

    using fluxel::common::Error;
    using fluxel::execution::Job;
    using fluxel::execution::JobId;
    using fluxel::execution::JobPortBinding;
    using fluxel::execution::TaskResult;
    using namespace fluxel::graph;

    struct Frame
    {
        std::int32_t value = 0;
    };

    struct Boxes
    {
        std::int32_t value = 0;
    };

    struct AddNode
    {
        std::int32_t delta = 1;

        using Inputs = fluxel::graph::Inputs<In<Frame, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = in.get<0>().value + delta;
            return TaskResult::ok();
        }
    };

    struct BranchNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame, 3>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>, Out<Control>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = in.get<0>().value;
            return TaskResult::ok();
        }
    };

    struct SinkNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame, 1>>;
        using Outputs = fluxel::graph::Outputs<>;

        TaskResult run(const Inputs&, Outputs&) { return TaskResult::ok(); }
    };

    struct JoinNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame, 1>, In<Control, 1>>;
        using Outputs = fluxel::graph::Outputs<Out<Boxes>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = in.get<0>().value;
            return TaskResult::ok();
        }
    };

    struct ZeroInputNode
    {
        using Inputs = fluxel::graph::Inputs<>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs&, Outputs&) { return TaskResult::ok(); }
    };

    struct PairNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame>, In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs&, Outputs&) { return TaskResult::ok(); }
    };

    TEST(GraphTest, BuildsChainAndInvokesNodeAdapter)
    {
        Graph g;
        auto src = g.source<Frame>();
        auto first = g.add_node(AddNode{5});
        auto second = g.add_node(AddNode{2});
        g.connect(src, first.in<0>());
        g.connect(first.out<0>(), second.in<0>());
        g.build();

        EXPECT_TRUE(g.built());
        EXPECT_EQ(g.node_count(), 2u);
        EXPECT_EQ(g.source_layout(), fluxel::memory::layout_of<Frame>());
        ASSERT_EQ(g.source_routes().size(), 1u);
        EXPECT_EQ(g.source_routes()[0], (PortRef{0, 0}));

        const NodeInfo& n0 = g.node(0);
        ASSERT_EQ(n0.input_count, 1u);
        ASSERT_EQ(n0.output_count, 1u);
        EXPECT_EQ(n0.inputs[0].layout, fluxel::memory::layout_of<Frame>());
        EXPECT_EQ(n0.inputs[0].queue_depth, 2u);
        EXPECT_EQ(n0.outputs[0].layout, fluxel::memory::layout_of<Frame>());
        ASSERT_EQ(n0.outputs[0].route_count, 1u);
        EXPECT_EQ(n0.outputs[0].routes[0], (PortRef{1, 0}));
        EXPECT_NE(n0.task.fn, nullptr);
        EXPECT_NE(n0.task.node_state, nullptr);

        const NodeInfo& n1 = g.node(1);
        EXPECT_EQ(n1.outputs[0].route_count, 0u);
        EXPECT_EQ(n1.outputs[0].routes, nullptr);

        fluxel::memory::HostMemoryPool memory_pool;
        fluxel::buffer::SlotPool slot_pool(
            memory_pool,
            std::vector<fluxel::buffer::LayoutRegionSpec>{
                fluxel::buffer::LayoutRegionSpec{fluxel::memory::layout_of<Frame>(), 2}});
        const fluxel::buffer::LayoutId layout_id{0};
        fluxel::buffer::Slot input_slot = slot_pool.try_acquire(layout_id);
        fluxel::buffer::Slot output_slot = slot_pool.try_acquire(layout_id);
        ASSERT_TRUE(input_slot.valid());
        ASSERT_TRUE(output_slot.valid());

        fluxel::memory::as_typed<Frame>(input_slot.bytes())[0].value = 10;
        Job job(JobId{1}, &n0.task, 0, std::vector<JobPortBinding>{{0, std::move(input_slot)}},
                std::vector<JobPortBinding>{{0, std::move(output_slot)}});
        const TaskResult result = n0.task.fn(job, n0.task.node_state);
        EXPECT_TRUE(result.success);
        EXPECT_EQ(fluxel::memory::as_typed<Frame>(job.output(0)->slot.bytes())[0].value, 15);
    }

    TEST(GraphTest, BuildsFanoutFaninAndControlRoutes)
    {
        Graph g;
        auto src = g.source<Frame>();
        auto branch = g.add_node(BranchNode{});
        auto sink = g.add_node(SinkNode{});
        auto join = g.add_node(JoinNode{});

        g.connect(src, branch.in<0>());
        g.connect(branch.out<0>(), sink.in<0>());
        g.connect(branch.out<0>(), join.in<0>());
        g.connect(branch.out<1>(), join.in<1>());
        g.build();

        EXPECT_EQ(g.source_routes().size(), 1u);
        EXPECT_EQ(g.source_routes()[0], (PortRef{0, 0}));

        const NodeInfo& branch_info = g.node(0);
        EXPECT_EQ(branch_info.inputs[0].queue_depth, 3u);
        ASSERT_EQ(branch_info.outputs[0].route_count, 2u);
        EXPECT_EQ(branch_info.outputs[0].routes[0], (PortRef{1, 0}));
        EXPECT_EQ(branch_info.outputs[0].routes[1], (PortRef{2, 0}));
        ASSERT_EQ(branch_info.outputs[1].route_count, 1u);
        EXPECT_EQ(branch_info.outputs[1].routes[0], (PortRef{2, 1}));
        EXPECT_TRUE(branch_info.outputs[1].layout.empty());

        const NodeInfo& join_info = g.node(2);
        ASSERT_EQ(join_info.input_count, 2u);
        EXPECT_TRUE(join_info.inputs[1].layout.empty());

        const NodeInfo& sink_info = g.node(1);
        EXPECT_EQ(sink_info.output_count, 0u);
    }

    TEST(GraphTest, RejectsInvalidGraphConstruction)
    {
        {
            Graph g;
            (void)g.add_node(AddNode{});
            EXPECT_THROW(g.build(), Error);
        }
        {
            Graph g;
            (void)g.source<Frame>();
            EXPECT_THROW((void)g.source<Frame>(), Error);
        }
        {
            Graph g;
            auto src = g.source<Frame>();
            auto node = g.add_node(AddNode{});
            g.connect(src, node.in<0>());
            EXPECT_THROW(g.connect(src, node.in<0>()), Error);
        }
        {
            Graph g;
            auto src = g.source<Frame>();
            auto node = g.add_node(AddNode{});
            (void)src;
            (void)node;
            EXPECT_THROW(g.build(), Error);
        }
        {
            Graph g;
            auto src = g.source<Frame>();
            auto node = g.add_node(ZeroInputNode{});
            (void)src;
            (void)node;
            EXPECT_THROW(g.build(), Error);
        }
        {
            Graph g;
            auto src = g.source<Frame>();
            auto a = g.add_node(PairNode{});
            auto b = g.add_node(PairNode{});
            g.connect(src, a.in<0>());
            g.connect(src, b.in<1>());
            g.connect(a.out<0>(), b.in<0>());
            g.connect(b.out<0>(), a.in<1>());
            EXPECT_THROW(g.build(), Error);
        }
    }

} // namespace
