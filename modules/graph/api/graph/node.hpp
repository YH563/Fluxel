#pragma once

#include "execution/execution.hpp"
#include "graph/port.hpp"

#include <concepts>
#include <type_traits>

namespace fluxel::graph {

    namespace detail {

        /// 判断 T 是否为 Inputs<...>。 Whether T is Inputs<...>.
        template <typename T> struct IsInputs : std::false_type
        {
        };

        template <typename... Ports> struct IsInputs<Inputs<Ports...>> : std::true_type
        {
        };

        /// 判断 T 是否为 Outputs<...>。 Whether T is Outputs<...>.
        template <typename T> struct IsOutputs : std::false_type
        {
        };

        template <typename... Ports> struct IsOutputs<Outputs<Ports...>> : std::true_type
        {
        };

        /// 是否声明 Inputs/Outputs 别名。 Whether Inputs/Outputs aliases exist.
        template <typename T>
        concept HasPortLists = requires
        {
            typename T::Inputs;
            typename T::Outputs;
        };

        /// 是否具有合法 run(const Inputs&, Outputs&) -> TaskResult。 Whether run matches contract.
        template <typename T>
        concept HasRun = requires(T& node, const typename T::Inputs& in, typename T::Outputs& out)
        {
            {
                node.run(in, out)
                } -> std::same_as<execution::TaskResult>;
        };

        template <typename T> struct IsNode : std::false_type
        {
        };

        /// 端口列表类型正确且 run 契约满足时才为节点。 Node only with valid port lists and run.
        template <HasPortLists T>
        requires IsInputs<typename T::Inputs>::value &&
            IsOutputs<typename T::Outputs>::value struct IsNode<T> : std::bool_constant<HasRun<T>>
        {
        };

    } // namespace detail

    /// 节点 concept：带 Inputs/Outputs 端口列表与 run 方法的 callable。 Node concept: callable
    /// with Inputs/Outputs port lists and run method.
    template <typename T>
    concept Node = detail::IsNode<std::remove_cvref_t<T>>::value;

} // namespace fluxel::graph
