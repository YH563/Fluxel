#pragma once

#include "common/common.hpp"
#include "memory/memory.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>

namespace fluxel::graph {

    /// 空布局控制 Token 类型。 Control token type with empty layout.
    struct Control
    {
    };

    /// 端口类型特征：layout 与视图类型。 Port traits: layout and view type.
    template <typename T> struct PortTraits
    {
        using const_view = const T&;
        using view = T&;

        static memory::Layout layout() noexcept { return memory::layout_of<T>(); }
    };

    /// Control 端口无 payload。 Control ports carry no payload.
    template <> struct PortTraits<Control>
    {
        using const_view = Control;
        using view = Control;

        static memory::Layout layout() noexcept { return memory::Layout{}; }
    };

    /// 输入端口声明：类型 + 边缓冲深度。 Input port: type and edge buffer depth.
    template <typename T, std::size_t QueueDepth = 1> struct In
    {
        using type = T;
        static constexpr std::size_t queue_depth = QueueDepth;

        static memory::Layout layout() noexcept { return PortTraits<T>::layout(); }
    };

    /// 输出端口声明：类型。 Output port: type.
    template <typename T> struct Out
    {
        using type = T;

        static memory::Layout layout() noexcept { return PortTraits<T>::layout(); }
    };

    namespace detail {

        template <typename Port> struct InputPortTraits;

        template <typename T, std::size_t QueueDepth> struct InputPortTraits<In<T, QueueDepth>>
        {
            using value_type = T;
            static constexpr std::size_t depth = QueueDepth;

            static memory::Layout layout() noexcept { return PortTraits<T>::layout(); }
        };

        template <typename Port> struct OutputPortTraits;

        template <typename T> struct OutputPortTraits<Out<T>>
        {
            using value_type = T;

            static memory::Layout layout() noexcept { return PortTraits<T>::layout(); }
        };

        template <typename Port>
        concept InputPort = requires
        {
            typename InputPortTraits<Port>::value_type;
        };

        template <typename Port>
        concept OutputPort = requires
        {
            typename OutputPortTraits<Port>::value_type;
        };

        template <typename T> const T& read_typed(memory::ConstByteSpan bytes)
        {
            if (bytes.size() < sizeof(T) || bytes.data() == nullptr ||
                reinterpret_cast<std::uintptr_t>(bytes.data()) % alignof(T) != 0) {
                throw common::Error("Inputs::get: storage is too small or misaligned");
            }
            return *reinterpret_cast<const T*>(bytes.data());
        }

        template <typename T> T& write_typed(memory::ByteSpan bytes)
        {
            if (bytes.size() < sizeof(T) || bytes.data() == nullptr ||
                reinterpret_cast<std::uintptr_t>(bytes.data()) % alignof(T) != 0) {
                throw common::Error("Outputs::get: storage is too small or misaligned");
            }
            return *reinterpret_cast<T*>(bytes.data());
        }

    } // namespace detail

    /// 类型化输入端口视图；端口数量由模板参数个数确定。 Typed input view; port count is arity.
    template <typename... Ports> class Inputs
    {
        static_assert((detail::InputPort<Ports> && ...),
                      "Inputs ports must be declared as In<T, Depth>");

    public:
        static constexpr std::size_t port_count = sizeof...(Ports);

        template <std::size_t I> using port_decl = std::tuple_element_t<I, std::tuple<Ports...>>;
        template <std::size_t I>
        using value_type = typename detail::InputPortTraits<port_decl<I>>::value_type;
        template <std::size_t I> using const_view = typename PortTraits<value_type<I>>::const_view;

        template <std::size_t I> static constexpr std::size_t queue_depth() noexcept
        {
            return detail::InputPortTraits<port_decl<I>>::depth;
        }

        /// 返回各输入端口的 layout 数组。 Layout array for all input ports.
        static std::array<memory::Layout, port_count> layouts() noexcept
        {
            return std::array<memory::Layout, port_count>{
                detail::InputPortTraits<Ports>::layout()...};
        }

        /// 从各端口字节视图构造输入视图；数量须匹配。 Builds view from port byte spans.
        static Inputs from_spans(std::span<const memory::ByteSpan> spans)
        {
            if (spans.size() != port_count) {
                throw common::Error("Inputs::from_spans: span count mismatch");
            }
            Inputs result;
            for (std::size_t i = 0; i < port_count; ++i) {
                result.storage_[i] = spans[i];
            }
            return result;
        }

        /// 读取指定输入端口；索引编译期校验。 Reads input port; index checked at compile time.
        template <std::size_t I> const_view<I> get() const
        {
            static_assert(I < port_count, "Inputs::get: port index out of range");
            using T = value_type<I>;
            if constexpr (std::is_same_v<T, Control>) {
                return Control{};
            } else {
                return detail::read_typed<T>(storage_[I]);
            }
        }

    private:
        std::array<memory::ConstByteSpan, port_count> storage_{};
    };

    /// 类型化输出端口视图；端口数量由模板参数个数确定。 Typed output view; port count is arity.
    template <typename... Ports> class Outputs
    {
        static_assert((detail::OutputPort<Ports> && ...),
                      "Outputs ports must be declared as Out<T>");

    public:
        static constexpr std::size_t port_count = sizeof...(Ports);

        template <std::size_t I> using port_decl = std::tuple_element_t<I, std::tuple<Ports...>>;
        template <std::size_t I>
        using value_type = typename detail::OutputPortTraits<port_decl<I>>::value_type;
        template <std::size_t I> using view = typename PortTraits<value_type<I>>::view;

        /// 返回各输出端口的 layout 数组。 Layout array for all output ports.
        static std::array<memory::Layout, port_count> layouts() noexcept
        {
            return std::array<memory::Layout, port_count>{
                detail::OutputPortTraits<Ports>::layout()...};
        }

        /// 从各端口字节视图构造输出视图；数量须匹配。 Builds view from port byte spans.
        static Outputs from_spans(std::span<const memory::ByteSpan> spans)
        {
            if (spans.size() != port_count) {
                throw common::Error("Outputs::from_spans: span count mismatch");
            }
            Outputs result;
            for (std::size_t i = 0; i < port_count; ++i) {
                result.storage_[i] = spans[i];
            }
            return result;
        }

        /// 访问指定输出端口；索引编译期校验。 Accesses output port; index checked at compile time.
        template <std::size_t I> view<I> get()
        {
            static_assert(I < port_count, "Outputs::get: port index out of range");
            using T = value_type<I>;
            if constexpr (std::is_same_v<T, Control>) {
                return Control{};
            } else {
                return detail::write_typed<T>(storage_[I]);
            }
        }

    private:
        std::array<memory::ByteSpan, port_count> storage_{};
    };

} // namespace fluxel::graph
