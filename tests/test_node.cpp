#include <gtest/gtest.h>

#include "graph/graph.hpp"

#include <cstdint>

namespace {

    using namespace fluxel::graph;

    struct Frame
    {
        std::uint32_t value = 0;
    };

    struct ValidNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        fluxel::execution::TaskResult run(const Inputs&, Outputs&)
        {
            return fluxel::execution::TaskResult::ok();
        }
    };

    struct ConstRunNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>, Out<Control>>;

        fluxel::execution::TaskResult run(const Inputs&, Outputs&) const
        {
            return fluxel::execution::TaskResult::ok();
        }
    };

    struct MissingRun
    {
        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;
    };

    struct NoPorts
    {
        fluxel::execution::TaskResult run() { return fluxel::execution::TaskResult::ok(); }
    };

    struct BadOutputType
    {
        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = int;

        fluxel::execution::TaskResult run(const Inputs&, int&)
        {
            return fluxel::execution::TaskResult::ok();
        }
    };

    struct WrongReturn
    {
        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        bool run(const Inputs&, Outputs&) { return true; }
    };

    struct WrongArgs
    {
        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        fluxel::execution::TaskResult run(int, int) { return fluxel::execution::TaskResult::ok(); }
    };

    static_assert(Node<ValidNode>);
    static_assert(Node<ConstRunNode>);
    static_assert(!Node<MissingRun>);
    static_assert(!Node<NoPorts>);
    static_assert(!Node<BadOutputType>);
    static_assert(!Node<WrongReturn>);
    static_assert(!Node<WrongArgs>);

    TEST(NodeConceptTest, AcceptsValidNodeTypes)
    {
        EXPECT_TRUE(Node<ValidNode>);
        EXPECT_TRUE(Node<ConstRunNode>);
        EXPECT_TRUE(Node<ValidNode&>);
        EXPECT_FALSE(Node<int>);
    }

} // namespace
