#include <gtest/gtest.h>

#include "graph/graph.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <type_traits>

namespace {

    using fluxel::common::Error;
    using namespace fluxel::graph;

    struct Frame
    {
        std::uint32_t id = 0;
        std::int32_t value = 0;
    };

    struct Boxes
    {
        std::uint32_t count = 0;
        std::uint32_t x = 0;
    };

    struct MyNode
    {
        using Inputs = fluxel::graph::Inputs<In<Frame, 2>, In<Control>>;
        using Outputs = fluxel::graph::Outputs<Out<Boxes>, Out<Control>>;
    };

    TEST(PortTemplateTest, ExposesCountsDepthsAndLayouts)
    {
        static_assert(MyNode::Inputs::port_count == 2);
        static_assert(MyNode::Outputs::port_count == 2);
        static_assert(MyNode::Inputs::queue_depth<0>() == 2);
        static_assert(MyNode::Inputs::queue_depth<1>() == 1);
        static_assert(std::is_same_v<MyNode::Inputs::value_type<0>, Frame>);
        static_assert(std::is_same_v<MyNode::Inputs::value_type<1>, Control>);
        static_assert(std::is_same_v<MyNode::Outputs::value_type<0>, Boxes>);
        static_assert(std::is_same_v<MyNode::Outputs::value_type<1>, Control>);

        const auto input_layouts = MyNode::Inputs::layouts();
        ASSERT_EQ(input_layouts.size(), 2u);
        EXPECT_EQ(input_layouts[0], fluxel::memory::layout_of<Frame>());
        EXPECT_TRUE(input_layouts[1].empty());

        const auto output_layouts = MyNode::Outputs::layouts();
        ASSERT_EQ(output_layouts.size(), 2u);
        EXPECT_EQ(output_layouts[0], fluxel::memory::layout_of<Boxes>());
        EXPECT_TRUE(output_layouts[1].empty());

        static_assert(fluxel::graph::Inputs<>::port_count == 0);
        static_assert(fluxel::graph::Outputs<>::port_count == 0);
        EXPECT_TRUE(fluxel::graph::Inputs<>::layouts().empty());
        EXPECT_TRUE(fluxel::graph::Outputs<>::layouts().empty());
    }

    TEST(PortViewTest, ReadsAndWritesTypedPorts)
    {
        Frame frame{7, 35};
        Boxes boxes{};
        const std::array<fluxel::memory::ByteSpan, 2> input_spans{
            std::as_writable_bytes(std::span<Frame>(&frame, 1)), {}};
        const std::array<fluxel::memory::ByteSpan, 2> output_spans{
            std::as_writable_bytes(std::span<Boxes>(&boxes, 1)), {}};

        auto inputs = MyNode::Inputs::from_spans(input_spans);
        auto outputs = MyNode::Outputs::from_spans(output_spans);

        EXPECT_EQ(inputs.get<0>().id, 7u);
        EXPECT_EQ(inputs.get<0>().value, 35);
        static_assert(std::is_same_v<decltype(inputs.get<1>()), Control>);
        (void)inputs.get<1>();

        outputs.get<0>().count = 3;
        outputs.get<0>().x = 100;
        static_assert(std::is_same_v<decltype(outputs.get<1>()), Control>);
        (void)outputs.get<1>();
        EXPECT_EQ(boxes.count, 3u);
        EXPECT_EQ(boxes.x, 100u);
    }

    TEST(PortViewTest, ValidatesSpanCountSizeAndAlignment)
    {
        Frame frame{1, 2};
        const std::array<fluxel::memory::ByteSpan, 1> too_few{
            std::as_writable_bytes(std::span<Frame>(&frame, 1))};
        EXPECT_THROW((void)MyNode::Inputs::from_spans(too_few), Error);

        std::array<fluxel::memory::ByteSpan, 2> spans{
            std::as_writable_bytes(std::span<Frame>(&frame, 1)), {}};
        const fluxel::memory::ByteSpan too_small(spans[0].data(), sizeof(Frame) - 1);
        spans[0] = too_small;
        auto short_inputs = MyNode::Inputs::from_spans(spans);
        EXPECT_THROW((void)short_inputs.get<0>(), Error);

        alignas(Frame) std::array<std::byte, sizeof(Frame) * 2> buffer{};
        spans[0] = fluxel::memory::ByteSpan(buffer).subspan(1, sizeof(Frame));
        auto misaligned = MyNode::Inputs::from_spans(spans);
        EXPECT_THROW((void)misaligned.get<0>(), Error);

        std::array<fluxel::memory::ByteSpan, 2> empty_spans{};
        auto empty_outputs = MyNode::Outputs::from_spans(empty_spans);
        EXPECT_THROW((void)empty_outputs.get<0>(), Error);
    }

} // namespace
