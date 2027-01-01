#pragma once

#include "common/common.hpp"
#include "execution/execution.hpp"
#include "graph/node.hpp"
#include "graph/port.hpp"
#include "memory/memory.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <span>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

namespace fluxel::graph {

    using NodeId = std::uint32_t;
    using PortIndex = std::uint32_t;

    inline constexpr NodeId source_node_id = std::numeric_limits<NodeId>::max();

    /// 端口引用：目标节点 + 端口下标。 Port reference: node id + port index.
    struct PortRef
    {
        NodeId node = 0;
        PortIndex port = 0;

        bool operator==(const PortRef&) const noexcept = default;
    };

    /// 输入端口信息：layout + 端口边队列深度。 Input port info: layout and queue depth.
    struct InputPortInfo
    {
        memory::Layout layout;
        std::uint32_t queue_depth = 1;
    };

    /// 输出端口信息：layout + 扇出目标列表。 Output port info: layout and fanout routes.
    struct OutputPortInfo
    {
        memory::Layout layout;
        std::uint32_t route_count = 0;
        std::unique_ptr<PortRef[]> routes;
    };

    /// 节点信息：端口数组 + 任务描述。 Node info: port arrays and task descriptor.
    struct NodeInfo
    {
        std::uint32_t input_count = 0;
        std::uint32_t output_count = 0;
        std::unique_ptr<InputPortInfo[]> inputs;
        std::unique_ptr<OutputPortInfo[]> outputs;
        execution::TaskDescriptor task;
    };

    template <typename T> struct OutputPortHandle
    {
        NodeId node = source_node_id;
        PortIndex port = 0;
        using value_type = T;
    };

    template <typename T> struct InputPortHandle
    {
        NodeId node = 0;
        PortIndex port = 0;
        using value_type = T;
    };

    template <typename T> class NodeHandle
    {
    public:
        NodeHandle() = default;

        NodeId id() const noexcept { return node_id_; }

        template <std::size_t I>
        InputPortHandle<typename T::Inputs::template value_type<I>> in() const
        {
            static_assert(I < T::Inputs::port_count, "NodeHandle::in: port index out of range");
            return {node_id_, static_cast<PortIndex>(I)};
        }

        template <std::size_t I>
        OutputPortHandle<typename T::Outputs::template value_type<I>> out() const
        {
            static_assert(I < T::Outputs::port_count, "NodeHandle::out: port index out of range");
            return {node_id_, static_cast<PortIndex>(I)};
        }

    private:
        friend class Graph;
        explicit NodeHandle(NodeId node_id) noexcept : node_id_(node_id) {}

        NodeId node_id_ = 0;
    };

    /// 静态有向无环图：节点/端口连接、编译期校验与固定数组产物。 Static DAG builder and data.
    class Graph
    {
    public:
        Graph() = default;
        Graph(const Graph&) = delete;
        Graph& operator=(const Graph&) = delete;
        Graph(Graph&&) noexcept = default;
        Graph& operator=(Graph&&) noexcept = default;
        ~Graph() = default;

        /// 声明唯一 Source 输出类型。 Declares the unique Source output type.
        template <typename T> OutputPortHandle<T> source()
        {
            ensure_mutable();
            if (has_source_) {
                throw common::Error("Graph::source: source already declared");
            }
            has_source_ = true;
            source_layout_ = PortTraits<T>::layout();
            return OutputPortHandle<T>{source_node_id, 0};
        }

        /// 添加节点实例；node 为持久状态/配置。 Adds a node instance; node is persistent state.
        template <Node T> NodeHandle<std::remove_cvref_t<T>> add_node(T&& node)
        {
            ensure_mutable();
            using NodeType = std::remove_cvref_t<T>;
            if (temp_nodes_.size() >= source_node_id) {
                throw common::Error("Graph::add_node: too many nodes");
            }

            auto instance = std::make_unique<NodeType>(std::forward<T>(node));
            const void* state = instance.get();

            TempNode temp;
            temp.owner = std::unique_ptr<void, void (*)(void*)>(
                instance.release(), [](void* ptr) { delete static_cast<NodeType*>(ptr); });
            temp.task = execution::TaskDescriptor{&invoke_node<NodeType>, const_cast<void*>(state),
                                                  execution::ExecutionMode::Sync};
            fill_inputs<NodeType>(temp);
            fill_outputs<NodeType>(temp);

            const NodeId id = static_cast<NodeId>(temp_nodes_.size());
            temp_nodes_.push_back(std::move(temp));
            return NodeHandle<NodeType>{id};
        }

        /// 连接输出端口到输入端口；输入端口只能连接一次。 Connects output to input port once.
        template <typename OutT, typename InT>
        void connect(OutputPortHandle<OutT> out, InputPortHandle<InT> in)
        {
            static_assert(std::is_same_v<OutT, InT>,
                          "Graph::connect: output/input port value types must match");
            ensure_mutable();

            const memory::Layout& out_layout = output_layout(out);
            const memory::Layout& in_layout = input_layout(in);
            if (!(out_layout == in_layout)) {
                throw common::Error("Graph::connect: port layouts do not match");
            }

            TempNode& dst = temp_nodes_.at(in.node);
            if (dst.input_connected[in.port]) {
                throw common::Error("Graph::connect: input port already connected");
            }
            dst.input_connected[in.port] = true;
            connections_.push_back(Connection{out.node, out.port, in.node, in.port});
        }

        /// 校验并固化成不可变数组产物；只能调用一次。 Validates and freezes graph data once.
        void build()
        {
            if (built_) {
                return;
            }
            if (!has_source_) {
                throw common::Error("Graph::build: source is required");
            }
            if (temp_nodes_.empty()) {
                throw common::Error("Graph::build: at least one node is required");
            }

            for (std::size_t i = 0; i < temp_nodes_.size(); ++i) {
                const TempNode& node = temp_nodes_[i];
                if (node.input_layouts.empty()) {
                    throw common::Error("Graph::build: node must have at least one input port");
                }
                for (std::size_t p = 0; p < node.input_connected.size(); ++p) {
                    if (!node.input_connected[p]) {
                        throw common::Error("Graph::build: node input port is not connected");
                    }
                }
            }

            validate_acyclic_and_reachable();

            const std::size_t n = temp_nodes_.size();
            node_entries_ = std::make_unique<NodeEntry[]>(n);

            std::vector<std::vector<PortRef>> source_routes;
            std::vector<std::vector<std::vector<PortRef>>> routes(n);
            for (std::size_t i = 0; i < n; ++i) {
                routes[i].resize(temp_nodes_[i].output_layouts.size());
            }
            for (const Connection& conn : connections_) {
                const PortRef dst{conn.dst_node, conn.dst_port};
                if (conn.src_node == source_node_id) {
                    source_routes.push_back({dst});
                } else {
                    routes[conn.src_node][conn.src_port].push_back(dst);
                }
            }

            source_route_count_ = static_cast<std::uint32_t>(source_routes.size());
            if (source_route_count_ != 0) {
                source_routes_ = std::make_unique<PortRef[]>(source_route_count_);
                for (std::size_t i = 0; i < source_route_count_; ++i) {
                    source_routes_[i] = source_routes[i][0];
                }
            }

            for (std::size_t i = 0; i < n; ++i) {
                TempNode& temp = temp_nodes_[i];
                NodeEntry& entry = node_entries_[i];
                NodeInfo& info = entry.info;
                info.input_count = static_cast<std::uint32_t>(temp.input_layouts.size());
                info.output_count = static_cast<std::uint32_t>(temp.output_layouts.size());
                info.inputs = std::make_unique<InputPortInfo[]>(info.input_count);
                for (std::size_t p = 0; p < info.input_count; ++p) {
                    info.inputs[p] = InputPortInfo{temp.input_layouts[p], temp.input_depths[p]};
                }
                info.outputs = std::make_unique<OutputPortInfo[]>(info.output_count);
                for (std::size_t p = 0; p < info.output_count; ++p) {
                    auto& out_routes = routes[i][p];
                    info.outputs[p].layout = temp.output_layouts[p];
                    info.outputs[p].route_count = static_cast<std::uint32_t>(out_routes.size());
                    if (!out_routes.empty()) {
                        info.outputs[p].routes = std::make_unique<PortRef[]>(out_routes.size());
                        for (std::size_t r = 0; r < out_routes.size(); ++r) {
                            info.outputs[p].routes[r] = out_routes[r];
                        }
                    }
                }
                entry.owner = std::move(temp.owner);
                info.task = temp.task;
                info.task.node_state = entry.owner.get();
            }

            node_count_ = static_cast<std::uint32_t>(n);
            temp_nodes_.clear();
            connections_.clear();
            built_ = true;
        }

        bool built() const noexcept { return built_; }
        std::uint32_t node_count() const noexcept { return node_count_; }

        const NodeInfo& node(NodeId id) const
        {
            if (!built_ || id >= node_count_) {
                throw common::Error("Graph::node: invalid node id");
            }
            return node_entries_[id].info;
        }

        const memory::Layout& source_layout() const
        {
            if (!built_) {
                throw common::Error("Graph::source_layout: graph is not built");
            }
            return source_layout_;
        }

        std::span<const PortRef> source_routes() const noexcept
        {
            return std::span<const PortRef>(source_routes_.get(), source_route_count_);
        }

    private:
        struct TempNode
        {
            std::unique_ptr<void, void (*)(void*)> owner{nullptr, nullptr};
            execution::TaskDescriptor task{};
            std::vector<memory::Layout> input_layouts;
            std::vector<std::uint32_t> input_depths;
            std::vector<bool> input_connected;
            std::vector<memory::Layout> output_layouts;
        };

        struct Connection
        {
            NodeId src_node;
            PortIndex src_port;
            NodeId dst_node;
            PortIndex dst_port;
        };

        struct NodeEntry
        {
            NodeInfo info;
            std::unique_ptr<void, void (*)(void*)> owner{nullptr, nullptr};
        };

        template <Node T>
        static execution::TaskResult invoke_node(execution::Job& job, void* node_state)
        {
            using In = typename T::Inputs;
            using Out = typename T::Outputs;
            constexpr std::size_t in_count = In::port_count;
            constexpr std::size_t out_count = Out::port_count;

            if (job.inputs().size() != in_count || job.outputs().size() != out_count) {
                return execution::TaskResult::fail("node port count mismatch");
            }

            std::array<memory::ByteSpan, in_count> input_spans{};
            for (std::size_t i = 0; i < in_count; ++i) {
                input_spans[i] = job.inputs()[i].slot.bytes();
            }
            std::array<memory::ByteSpan, out_count> output_spans{};
            for (std::size_t i = 0; i < out_count; ++i) {
                output_spans[i] = job.outputs()[i].slot.bytes();
            }

            auto inputs = In::from_spans(input_spans);
            auto outputs = Out::from_spans(output_spans);
            try {
                return static_cast<T*>(node_state)->run(inputs, outputs);
            } catch (const std::exception& error) {
                return execution::TaskResult::fail(error.what());
            } catch (...) {
                return execution::TaskResult::fail("node threw an unknown exception");
            }
        }

        template <Node T> static void fill_inputs(TempNode& temp)
        {
            constexpr std::size_t count = T::Inputs::port_count;
            const auto layouts = T::Inputs::layouts();
            temp.input_layouts.assign(layouts.begin(), layouts.end());
            temp.input_depths.resize(count);
            fill_depths<typename T::Inputs>(temp.input_depths, std::make_index_sequence<count>{});
            temp.input_connected.assign(count, false);
        }

        template <typename InList, std::size_t... Is>
        static void fill_depths(std::vector<std::uint32_t>& depths, std::index_sequence<Is...>)
        {
            depths = {static_cast<std::uint32_t>(InList::template queue_depth<Is>())...};
        }

        template <Node T> static void fill_outputs(TempNode& temp)
        {
            const auto layouts = T::Outputs::layouts();
            temp.output_layouts.assign(layouts.begin(), layouts.end());
        }

        template <typename T>
        const memory::Layout& output_layout(const OutputPortHandle<T>& out) const
        {
            if (out.node == source_node_id) {
                if (!has_source_ || out.port != 0) {
                    throw common::Error("Graph::connect: invalid source output port");
                }
                return source_layout_;
            }
            if (out.node >= temp_nodes_.size() ||
                out.port >= temp_nodes_[out.node].output_layouts.size()) {
                throw common::Error("Graph::connect: invalid output port");
            }
            return temp_nodes_[out.node].output_layouts[out.port];
        }

        template <typename T> const memory::Layout& input_layout(const InputPortHandle<T>& in) const
        {
            if (in.node >= temp_nodes_.size() ||
                in.port >= temp_nodes_[in.node].input_layouts.size()) {
                throw common::Error("Graph::connect: invalid input port");
            }
            return temp_nodes_[in.node].input_layouts[in.port];
        }

        void ensure_mutable() const
        {
            if (built_) {
                throw common::Error("Graph: graph is already built");
            }
        }

        void validate_acyclic_and_reachable() const
        {
            const std::size_t n = temp_nodes_.size();
            std::vector<std::vector<std::size_t>> edges(n);
            std::vector<std::size_t> indegree(n, 0);
            std::vector<char> reachable(n, 0);

            for (const Connection& conn : connections_) {
                if (conn.src_node == source_node_id) {
                    reachable[conn.dst_node] = 1;
                } else {
                    edges[conn.src_node].push_back(conn.dst_node);
                    ++indegree[conn.dst_node];
                }
            }

            // DAG 校验。 DAG check via Kahn.
            std::vector<std::size_t> ready;
            for (std::size_t i = 0; i < n; ++i) {
                if (indegree[i] == 0) {
                    ready.push_back(i);
                }
            }
            std::size_t visited = 0;
            for (std::size_t i = 0; i < ready.size(); ++i) {
                const std::size_t u = ready[i];
                ++visited;
                for (std::size_t v : edges[u]) {
                    if (--indegree[v] == 0) {
                        ready.push_back(v);
                    }
                }
            }
            if (visited != n) {
                throw common::Error("Graph::build: graph contains a cycle");
            }

            // Source 可达性。 Reachability from Source.
            std::vector<std::size_t> stack;
            for (std::size_t i = 0; i < n; ++i) {
                if (reachable[i]) {
                    stack.push_back(i);
                }
            }
            while (!stack.empty()) {
                const std::size_t u = stack.back();
                stack.pop_back();
                for (std::size_t v : edges[u]) {
                    if (!reachable[v]) {
                        reachable[v] = 1;
                        stack.push_back(v);
                    }
                }
            }
            for (std::size_t i = 0; i < n; ++i) {
                if (!reachable[i]) {
                    throw common::Error("Graph::build: node is not reachable from source");
                }
            }
        }

        bool has_source_ = false;
        memory::Layout source_layout_{};
        std::vector<TempNode> temp_nodes_;
        std::vector<Connection> connections_;
        std::uint32_t source_route_count_ = 0;
        std::unique_ptr<PortRef[]> source_routes_;
        std::uint32_t node_count_ = 0;
        std::unique_ptr<NodeEntry[]> node_entries_;
        bool built_ = false;
    };

} // namespace fluxel::graph
