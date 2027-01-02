#include "backend_cpu/backend_cpu.hpp"
#include "buffer/buffer.hpp"
#include "execution/execution.hpp"
#include "graph/graph.hpp"
#include "runtime/runtime.hpp"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <exception>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

namespace {

    using namespace fluxel::execution;
    using fluxel::buffer::LayoutRegionSpec;
    using fluxel::buffer::Slot;
    using fluxel::buffer::SlotPool;
    using fluxel::memory::HostMemoryPool;
    using namespace fluxel::graph;

    volatile std::int64_t direct_sink = 0;

    struct Frame
    {
        std::int32_t value = 0;
    };

    // 确定性混合计算；rounds == 0 时退化为简单加一。 Deterministic mix; rounds == 0 is v + 1.
    std::int32_t transform(std::int32_t value, int rounds)
    {
        if (rounds <= 0) {
            return value + 1;
        }
        std::uint32_t x = static_cast<std::uint32_t>(value) + 0x9e3779b9u;
        for (int i = 0; i < rounds; ++i) {
            x = x * 1664525u + 1013904223u;
            x ^= x >> 13;
        }
        return static_cast<std::int32_t>(x);
    }

    struct TransformNode
    {
        int rounds = 0;

        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = transform(in.get<0>().value, rounds);
            return TaskResult::ok();
        }
    };

    struct SumNode
    {
        std::shared_ptr<std::int64_t> sum;

        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<>;

        TaskResult run(const Inputs& in, Outputs&)
        {
            *sum += in.get<0>().value;
            return TaskResult::ok();
        }
    };

    struct FanoutSplitNode
    {
        int rounds = 0;

        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<Out<Frame>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = transform(in.get<0>().value, rounds);
            return TaskResult::ok();
        }
    };

    struct BranchSumNode
    {
        std::shared_ptr<std::int64_t> sum;

        using Inputs = fluxel::graph::Inputs<In<Frame>>;
        using Outputs = fluxel::graph::Outputs<>;

        TaskResult run(const Inputs& in, Outputs&)
        {
            *sum += in.get<0>().value;
            return TaskResult::ok();
        }
    };

    // 同步内联 Lane：只测调度器流转开销，不引入线程唤醒。 Inline lane: scheduler overhead only.
    class InlineLane final : public Lane
    {
    public:
        InlineLane(LaneId id, std::size_t, CompletionSink& sink) : id_(id), sink_(&sink) {}

        LaneId id() const noexcept override { return id_; }
        LaneCapability capability() const noexcept override { return LaneCapability::Cpu; }
        std::size_t execution_concurrency() const noexcept override { return 1; }
        bool supports_mode(ExecutionMode mode) const noexcept override
        {
            return mode == ExecutionMode::Sync;
        }

        bool try_submit(Job* job) noexcept override
        {
            if (closed_ || job == nullptr || job->task() == nullptr || job->task()->fn == nullptr) {
                return false;
            }
            CompletionResult result;
            result.started = std::chrono::steady_clock::now();
            try {
                const TaskDescriptor* task = job->task();
                TaskResult task_result = task->fn(*job, task->node_state);
                if (task_result.success) {
                    result.status = CompletionStatus::Success;
                } else {
                    result.status = CompletionStatus::Failed;
                    result.error = std::move(task_result.error);
                }
            } catch (const std::exception& error) {
                result.status = CompletionStatus::Failed;
                result.error = error.what();
            } catch (...) {
                result.status = CompletionStatus::Failed;
                result.error = "unknown exception in inline task";
            }
            result.completed = std::chrono::steady_clock::now();
            if (job->completion().fire(std::move(result))) {
                sink_->notify(job);
            }
            return true;
        }

        void close() noexcept override { closed_ = true; }
        void drain() override {}

    private:
        LaneId id_ = 0;
        CompletionSink* sink_ = nullptr;
        bool closed_ = false;
    };

    constexpr std::size_t large_frame_elements = 16384; // 64KB
    constexpr int large_branches = 4;

    struct LargeFrame
    {
        std::int32_t data[large_frame_elements]{};
    };

    struct LargeResult
    {
        std::uint64_t value = 0;
    };

    std::uint64_t scan_frame(const LargeFrame& frame, std::uint64_t seed)
    {
        const std::uint32_t mask = static_cast<std::uint32_t>(seed) * 2654435761u;
        std::uint64_t acc = seed * 0x9e3779b97f4a7c15ULL;
        for (std::size_t i = 0; i < large_frame_elements; ++i) {
            acc += static_cast<std::uint64_t>(static_cast<std::uint32_t>(frame.data[i]) ^ mask);
        }
        return acc;
    }

    struct LargeBranchNode
    {
        std::uint64_t seed = 1;

        using Inputs = fluxel::graph::Inputs<In<LargeFrame, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<LargeResult>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = scan_frame(in.get<0>(), seed);
            return TaskResult::ok();
        }
    };

    struct LargeJoinNode
    {
        using Inputs = fluxel::graph::Inputs<In<LargeResult, 2>, In<LargeResult, 2>,
                                             In<LargeResult, 2>, In<LargeResult, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<LargeResult>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = in.get<0>().value + in.get<1>().value + in.get<2>().value +
                                 in.get<3>().value;
            return TaskResult::ok();
        }
    };

    struct LargeSinkNode
    {
        std::shared_ptr<std::uint64_t> sum;

        using Inputs = fluxel::graph::Inputs<In<LargeResult, 2>>;
        using Outputs = fluxel::graph::Outputs<>;

        TaskResult run(const Inputs& in, Outputs&)
        {
            *sum += in.get<0>().value;
            return TaskResult::ok();
        }
    };

    constexpr std::size_t medium_frame_elements = 4096; // 16KB
    constexpr int medium_branches = 4;

    struct MediumFrame
    {
        std::int32_t data[medium_frame_elements]{};
    };

    struct Feature
    {
        std::uint64_t value = 0;
    };

    void downsample_frame(const LargeFrame& in, MediumFrame& out)
    {
        for (std::size_t i = 0; i < medium_frame_elements; ++i) {
            const std::uint32_t sum =
                static_cast<std::uint32_t>(in.data[i * 4]) +
                static_cast<std::uint32_t>(in.data[i * 4 + 1]) +
                static_cast<std::uint32_t>(in.data[i * 4 + 2]) +
                static_cast<std::uint32_t>(in.data[i * 4 + 3]);
            out.data[i] = static_cast<std::int32_t>(sum);
        }
    }

    std::uint64_t scan_medium(const MediumFrame& frame, std::uint64_t seed)
    {
        const std::uint32_t mask = static_cast<std::uint32_t>(seed) * 2246822519u;
        std::uint64_t acc = seed * 0x9e3779b97f4a7c15ULL;
        for (std::size_t i = 0; i < medium_frame_elements; ++i) {
            acc += static_cast<std::uint64_t>(static_cast<std::uint32_t>(frame.data[i]) ^ mask);
        }
        return acc;
    }

    struct DownsampleNode
    {
        using Inputs = fluxel::graph::Inputs<In<LargeFrame, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<MediumFrame>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            downsample_frame(in.get<0>(), out.get<0>());
            return TaskResult::ok();
        }
    };

    struct FullScanNode
    {
        std::uint64_t seed = 1;

        using Inputs = fluxel::graph::Inputs<In<LargeFrame, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<Feature>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = scan_frame(in.get<0>(), seed);
            return TaskResult::ok();
        }
    };

    struct MediumScanNode
    {
        std::uint64_t seed = 1;

        using Inputs = fluxel::graph::Inputs<In<MediumFrame, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<Feature>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = scan_medium(in.get<0>(), seed);
            return TaskResult::ok();
        }
    };

    struct Join3Node
    {
        using Inputs = fluxel::graph::Inputs<In<Feature, 2>, In<Feature, 2>, In<Feature, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<Feature>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = in.get<0>().value + in.get<1>().value + in.get<2>().value;
            return TaskResult::ok();
        }
    };

    struct Join4FeatureNode
    {
        using Inputs = fluxel::graph::Inputs<In<Feature, 2>, In<Feature, 2>, In<Feature, 2>,
                                             In<Feature, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<Feature>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = in.get<0>().value + in.get<1>().value + in.get<2>().value +
                                 in.get<3>().value;
            return TaskResult::ok();
        }
    };

    struct Join2FeatureNode
    {
        using Inputs = fluxel::graph::Inputs<In<Feature, 2>, In<Feature, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<Feature>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = in.get<0>().value + in.get<1>().value;
            return TaskResult::ok();
        }
    };

    struct FeatureSinkNode
    {
        std::shared_ptr<std::uint64_t> sum;

        using Inputs = fluxel::graph::Inputs<In<Feature, 2>>;
        using Outputs = fluxel::graph::Outputs<>;

        TaskResult run(const Inputs& in, Outputs&)
        {
            *sum += in.get<0>().value;
            return TaskResult::ok();
        }
    };

    constexpr std::size_t huge_frame_elements = 65536; // 256KB
    constexpr int huge_branches = 8;

    struct HugeFrame
    {
        std::int32_t data[huge_frame_elements]{};
    };

    struct HugeResult
    {
        std::uint64_t value = 0;
    };

    using MemcpyFn = void* (*)(void*, const void*, std::size_t);
    volatile MemcpyFn memcpy_sink = &std::memcpy;

    void copy_huge_frame(HugeFrame& dst, const HugeFrame& src)
    {
        (void)memcpy_sink(&dst, &src, sizeof(HugeFrame));
    }

    std::uint64_t scan_huge(const HugeFrame& frame, std::uint64_t seed)
    {
        const std::uint32_t mask = static_cast<std::uint32_t>(seed) * 3266489917u;
        std::uint64_t acc = seed * 0x9e3779b97f4a7c15ULL;
        for (std::size_t i = 0; i < huge_frame_elements; ++i) {
            acc += static_cast<std::uint64_t>(static_cast<std::uint32_t>(frame.data[i]) ^ mask);
        }
        return acc;
    }

    struct HugeBranchNode
    {
        std::uint64_t seed = 1;

        using Inputs = fluxel::graph::Inputs<In<HugeFrame, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<HugeResult>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = scan_huge(in.get<0>(), seed);
            return TaskResult::ok();
        }
    };

    struct Join8HugeNode
    {
        using Inputs = fluxel::graph::Inputs<In<HugeResult, 2>, In<HugeResult, 2>,
                                             In<HugeResult, 2>, In<HugeResult, 2>,
                                             In<HugeResult, 2>, In<HugeResult, 2>,
                                             In<HugeResult, 2>, In<HugeResult, 2>>;
        using Outputs = fluxel::graph::Outputs<Out<HugeResult>>;

        TaskResult run(const Inputs& in, Outputs& out)
        {
            out.get<0>().value = in.get<0>().value + in.get<1>().value + in.get<2>().value +
                                 in.get<3>().value + in.get<4>().value + in.get<5>().value +
                                 in.get<6>().value + in.get<7>().value;
            return TaskResult::ok();
        }
    };

    struct HugeSinkNode
    {
        std::shared_ptr<std::uint64_t> sum;

        using Inputs = fluxel::graph::Inputs<In<HugeResult, 2>>;
        using Outputs = fluxel::graph::Outputs<>;

        TaskResult run(const Inputs& in, Outputs&)
        {
            *sum += in.get<0>().value;
            return TaskResult::ok();
        }
    };

    struct Stats
    {
        double median_ms = 0.0;
        double min_ms = 0.0;
        double ns_per_key = 0.0;
        double keys_per_sec = 0.0;
        std::int64_t checksum = 0;
    };

    template <typename Fn> Stats measure(int keys, int warmup, int repeat, Fn&& fn)
    {
        for (int i = 0; i < warmup; ++i) {
            (void)fn();
        }
        std::vector<double> samples;
        samples.reserve(static_cast<std::size_t>(repeat));
        for (int i = 0; i < repeat; ++i) {
            const auto start = std::chrono::steady_clock::now();
            (void)fn();
            const auto end = std::chrono::steady_clock::now();
            samples.push_back(std::chrono::duration<double, std::milli>(end - start).count());
        }
        std::sort(samples.begin(), samples.end());
        Stats stats;
        stats.median_ms = samples[samples.size() / 2];
        stats.min_ms = samples.front();
        const double seconds = stats.median_ms / 1000.0;
        stats.ns_per_key = seconds * 1e9 / static_cast<double>(keys);
        stats.keys_per_sec = seconds > 0.0 ? static_cast<double>(keys) / seconds : 0.0;
        return stats;
    }

    template <typename LaneT> struct SchedulerBench
    {
        HostMemoryPool memory;
        std::vector<LayoutRegionSpec> regions;
        SlotPool slots;
        JobPool jobs;
        fluxel::runtime::SchedulerInbox inbox;
        LaneT lane;
        fluxel::runtime::Scheduler scheduler;

        SchedulerBench(const Graph& graph, std::size_t frame_capacity, std::size_t job_capacity,
                       std::size_t workers)
            : SchedulerBench(graph,
                             std::vector<LayoutRegionSpec>{LayoutRegionSpec{
                                 fluxel::memory::layout_of<Frame>(), frame_capacity}},
                             frame_capacity, job_capacity, workers)
        {
        }

        SchedulerBench(const Graph& graph, std::vector<LayoutRegionSpec> region_specs,
                       std::size_t source_capacity, std::size_t job_capacity, std::size_t workers)
            : memory(), regions(std::move(region_specs)), slots(memory, regions), jobs(job_capacity),
              inbox(job_capacity, source_capacity), lane(0, workers, inbox),
              scheduler(graph, slots, jobs, lane, inbox)
        {
        }

        ~SchedulerBench() { scheduler.stop(); }

        void run_keys(const std::vector<Frame>& inputs)
        {
            for (const Frame& frame : inputs) {
                Slot slot = scheduler.acquire_source_slot();
                if (!slot.valid()) {
                    std::fprintf(stderr, "acquire_source_slot failed\n");
                    std::abort();
                }
                fluxel::memory::as_typed<Frame>(slot.bytes())[0] = frame;
                if (!scheduler.commit_source(std::move(slot))) {
                    std::fprintf(stderr, "commit_source failed\n");
                    std::abort();
                }
            }
            scheduler.run_until_idle();
        }
    };

    std::vector<Frame> make_inputs(int keys)
    {
        std::vector<Frame> inputs(static_cast<std::size_t>(keys));
        for (int i = 0; i < keys; ++i) {
            inputs[static_cast<std::size_t>(i)].value = i + 1;
        }
        return inputs;
    }

    void print_row(const char* name, int keys, const Stats& direct, const Stats& scheduler)
    {
        const double ratio = direct.median_ms > 0.0 ? scheduler.median_ms / direct.median_ms : 0.0;
        std::printf("%-28s %8d  %10.3f  %10.3f  %10.1f  %10.1f  %7.2fx\n", name, keys,
                    direct.median_ms, scheduler.median_ms, direct.ns_per_key, scheduler.ns_per_key,
                    ratio);
    }

    template <typename LaneT>
    void bench_chain(const char* name, int nodes, int rounds, int keys, int warmup, int repeat,
                     int workers = 1)
    {
        Graph graph;
        auto src = graph.source<Frame>();
        NodeHandle<TransformNode> previous;
        for (int i = 0; i < nodes; ++i) {
            auto node = graph.add_node(TransformNode{rounds});
            if (i == 0) {
                graph.connect(src, node.in<0>());
            } else {
                graph.connect(previous.out<0>(), node.in<0>());
            }
            previous = node;
        }
        auto sum_state = std::make_shared<std::int64_t>(0);
        auto sink = graph.add_node(SumNode{sum_state});
        graph.connect(previous.out<0>(), sink.in<0>());
        graph.build();

        const auto inputs = make_inputs(keys);
        SchedulerBench<LaneT> bench(graph, static_cast<std::size_t>(keys) + 1024, 64,
                                    static_cast<std::size_t>(workers));

        auto scheduler_iteration = [&]() {
            const std::int64_t before = *sum_state;
            bench.run_keys(inputs);
            return *sum_state - before;
        };
        auto direct_iteration = [&]() -> std::int64_t {
            std::int64_t total = 0;
            for (const Frame& input : inputs) {
                std::int32_t value = input.value;
                for (int i = 0; i < nodes; ++i) {
                    value = transform(value, rounds);
                }
                total += value;
            }
            direct_sink = total;
            return total;
        };

        Stats direct = measure(keys, warmup, repeat, direct_iteration);
        direct.checksum = direct_iteration();
        Stats scheduler = measure(keys, warmup, repeat, scheduler_iteration);
        scheduler.checksum = scheduler_iteration();
        print_row(name, keys, direct, scheduler);
        if (direct.checksum != scheduler.checksum) {
            std::fprintf(stderr, "checksum mismatch for %s\n", name);
            std::exit(1);
        }
    }

    template <typename LaneT>
    void bench_fanout(const char* name, int branches, int rounds, int keys, int warmup, int repeat)
    {
        Graph graph;
        auto src = graph.source<Frame>();
        auto split = graph.add_node(FanoutSplitNode{rounds});
        graph.connect(src, split.in<0>());
        auto sum_state = std::make_shared<std::int64_t>(0);
        std::vector<NodeHandle<BranchSumNode>> sinks;
        sinks.reserve(static_cast<std::size_t>(branches));
        for (int i = 0; i < branches; ++i) {
            sinks.push_back(graph.add_node(BranchSumNode{sum_state}));
            graph.connect(split.out<0>(), sinks.back().in<0>());
        }
        graph.build();

        const auto inputs = make_inputs(keys);
        SchedulerBench<LaneT> bench(graph, static_cast<std::size_t>(keys) + 1024, 64, 1);

        auto scheduler_iteration = [&]() {
            const std::int64_t before = *sum_state;
            bench.run_keys(inputs);
            return *sum_state - before;
        };
        auto direct_iteration = [&]() -> std::int64_t {
            std::int64_t total = 0;
            for (const Frame& input : inputs) {
                const std::int32_t value = transform(input.value, rounds);
                for (int i = 0; i < branches; ++i) {
                    total += value;
                }
            }
            direct_sink = total;
            return total;
        };

        Stats direct = measure(keys, warmup, repeat, direct_iteration);
        direct.checksum = direct_iteration();
        Stats scheduler = measure(keys, warmup, repeat, scheduler_iteration);
        scheduler.checksum = scheduler_iteration();
        print_row(name, keys, direct, scheduler);
        if (direct.checksum != scheduler.checksum) {
            std::fprintf(stderr, "checksum mismatch for %s\n", name);
            std::exit(1);
        }
    }

    template <typename FrameT, typename LaneT>
    void run_stream(SchedulerBench<LaneT>& bench, const std::vector<FrameT>& inputs)
    {
        for (const FrameT& frame : inputs) {
            for (;;) {
                Slot slot = bench.scheduler.acquire_source_slot();
                if (slot.valid()) {
                    fluxel::memory::as_typed<FrameT>(slot.bytes())[0] = frame;
                    if (!bench.scheduler.commit_source(std::move(slot))) {
                        std::fprintf(stderr, "commit_source failed\n");
                        std::abort();
                    }
                    break;
                }
                bench.scheduler.pump();
                std::this_thread::yield();
            }
            bench.scheduler.pump();
        }
        bench.scheduler.run_until_idle();
    }

    std::uint64_t direct_large_chunk(const std::vector<LargeFrame>& inputs, std::size_t begin,
                                     std::size_t step, std::vector<LargeFrame>& work)
    {
        std::uint64_t total = 0;
        for (std::size_t i = begin; i < inputs.size(); i += step) {
            work[0] = inputs[i];
            for (int b = 0; b < large_branches; ++b) {
                total += scan_frame(work[0], static_cast<std::uint64_t>(b + 1));
            }
        }
        direct_sink = static_cast<std::int64_t>(total);
        return total;
    }

    void bench_large_stream(int keys, int warmup, int repeat)
    {
        Graph graph;
        auto src = graph.source<LargeFrame>();
        std::vector<NodeHandle<LargeBranchNode>> branches;
        branches.reserve(large_branches);
        for (int b = 0; b < large_branches; ++b) {
            branches.push_back(
                graph.add_node(LargeBranchNode{static_cast<std::uint64_t>(b + 1)}));
            graph.connect(src, branches.back().in<0>());
        }
        auto join = graph.add_node(LargeJoinNode{});
        graph.connect(branches[0].out<0>(), join.in<0>());
        graph.connect(branches[1].out<0>(), join.in<1>());
        graph.connect(branches[2].out<0>(), join.in<2>());
        graph.connect(branches[3].out<0>(), join.in<3>());
        auto sink_state = std::make_shared<std::uint64_t>(0);
        auto sink = graph.add_node(LargeSinkNode{sink_state});
        graph.connect(join.out<0>(), sink.in<0>());
        graph.build();

        std::vector<LargeFrame> inputs(static_cast<std::size_t>(keys));
        for (int k = 0; k < keys; ++k) {
            for (std::size_t i = 0; i < large_frame_elements; ++i) {
                inputs[static_cast<std::size_t>(k)].data[i] =
                    static_cast<std::int32_t>(k * 31 + static_cast<int>(i));
            }
        }

        constexpr std::size_t frame_slots = 64;
        constexpr std::size_t result_slots = 64;
        const auto make_regions = [] {
            return std::vector<LayoutRegionSpec>{
                LayoutRegionSpec{fluxel::memory::layout_of<LargeFrame>(), frame_slots},
                LayoutRegionSpec{fluxel::memory::layout_of<LargeResult>(), result_slots}};
        };

        // 直接单线程。 Direct single-thread.
        Stats direct1;
        {
            std::vector<LargeFrame> work(1);
            auto fn = [&] { return direct_large_chunk(inputs, 0, 1, work); };
            direct1 = measure(keys, warmup, repeat, fn);
            direct1.checksum = static_cast<std::int64_t>(fn());
        }

        // 直接 4 线程按帧分片。 Direct 4-thread frame-parallel.
        Stats direct4;
        {
            auto fn = [&] {
                std::vector<std::thread> threads;
                std::vector<std::uint64_t> partial(4, 0);
                for (std::size_t t = 0; t < 4; ++t) {
                    threads.emplace_back([&, t] {
                        std::vector<LargeFrame> work(1);
                        partial[t] = direct_large_chunk(inputs, t, 4, work);
                    });
                }
                for (std::thread& th : threads) {
                    th.join();
                }
                return partial[0] + partial[1] + partial[2] + partial[3];
            };
            direct4 = measure(keys, warmup, repeat, fn);
            direct4.checksum = static_cast<std::int64_t>(fn());
        }

        auto run_sched = [&](auto& bench) {
            auto fn = [&] {
                const std::uint64_t before = *sink_state;
                run_stream<LargeFrame>(bench, inputs);
                return *sink_state - before;
            };
            Stats stats = measure(keys, warmup, repeat, fn);
            stats.checksum = static_cast<std::int64_t>(fn());
            return stats;
        };
        const std::int64_t expected = direct1.checksum;

        Stats inline_sched;
        {
            SchedulerBench<InlineLane> bench(graph, make_regions(), frame_slots, 64, 1);
            inline_sched = run_sched(bench);
        }
        Stats cpu1;
        {
            SchedulerBench<fluxel::backend_cpu::CpuLane> bench(graph, make_regions(), frame_slots, 64, 1);
            cpu1 = run_sched(bench);
        }
        Stats cpu4;
        {
            SchedulerBench<fluxel::backend_cpu::CpuLane> bench(graph, make_regions(), frame_slots, 64, 4);
            cpu4 = run_sched(bench);
        }
        if (inline_sched.checksum != expected || cpu1.checksum != expected ||
            cpu4.checksum != expected || direct4.checksum != expected) {
            std::fprintf(stderr, "large-stream checksum mismatch\n");
            std::exit(1);
        }

        const double payload_mb =
            static_cast<double>(keys) * static_cast<double>(sizeof(LargeFrame)) / (1024.0 * 1024.0);
        const auto mbps = [&](const Stats& s) {
            const double sec = s.median_ms / 1000.0;
            return sec > 0.0 ? payload_mb / sec : 0.0;
        };
        std::printf("\nLarge stream: 64KB/frame, 4 branches, keys=%d\n", keys);
        std::printf("%-28s %10s  %10s  %10s  %10s  %8s  %10s\n", "case", "direct(ms)",
                    "sched(ms)", "direct MB/s", "sched MB/s", "ratio", "sched ns/key");
        auto row = [&](const char* name, const Stats& d, const Stats& s) {
            const double ratio = d.median_ms > 0.0 ? s.median_ms / d.median_ms : 0.0;
            std::printf("%-28s %10.3f  %10.3f  %10.1f  %10.1f  %7.2fx  %10.1f\n", name,
                        d.median_ms, s.median_ms, mbps(d), mbps(s), ratio,
                        s.median_ms * 1e6 / static_cast<double>(keys));
        };
        row("1-thread vs inline", direct1, inline_sched);
        row("1-thread vs cpu-1w", direct1, cpu1);
        row("4-thread vs cpu-4w", direct4, cpu4);
        std::printf("direct 4-thread speedup vs 1-thread: %.2fx\n",
                    direct1.median_ms / direct4.median_ms);
        std::printf("sched 4w speedup vs sched 1w: %.2fx\n", cpu1.median_ms / cpu4.median_ms);
    }

    struct ComplexWork
    {
        LargeFrame large;
        MediumFrame medium;
    };

    std::uint64_t direct_complex_chunk(const std::vector<LargeFrame>& inputs, std::size_t begin,
                                       std::size_t step, std::vector<ComplexWork>& work)
    {
        std::uint64_t total = 0;
        for (std::size_t i = begin; i < inputs.size(); i += step) {
            work[0].large = inputs[i];
            downsample_frame(work[0].large, work[0].medium);
            for (std::uint64_t seed = 1; seed <= 3; ++seed) {
                total += scan_frame(work[0].large, seed);
            }
            for (std::uint64_t seed = 4; seed <= 7; ++seed) {
                total += scan_medium(work[0].medium, seed);
            }
        }
        direct_sink = static_cast<std::int64_t>(total);
        return total;
    }

    void bench_complex_stream(int keys, int warmup, int repeat)
    {
        Graph graph;
        auto src = graph.source<LargeFrame>();
        auto downsample = graph.add_node(DownsampleNode{});
        graph.connect(src, downsample.in<0>());

        std::vector<NodeHandle<FullScanNode>> full_scans;
        for (std::uint64_t seed = 1; seed <= 3; ++seed) {
            full_scans.push_back(graph.add_node(FullScanNode{seed}));
            graph.connect(src, full_scans.back().in<0>());
        }

        std::vector<NodeHandle<MediumScanNode>> medium_scans;
        for (int i = 0; i < medium_branches; ++i) {
            medium_scans.push_back(graph.add_node(
                MediumScanNode{static_cast<std::uint64_t>(4 + i)}));
            graph.connect(downsample.out<0>(), medium_scans.back().in<0>());
        }

        auto join3 = graph.add_node(Join3Node{});
        graph.connect(full_scans[0].out<0>(), join3.in<0>());
        graph.connect(full_scans[1].out<0>(), join3.in<1>());
        graph.connect(full_scans[2].out<0>(), join3.in<2>());

        auto join4 = graph.add_node(Join4FeatureNode{});
        graph.connect(medium_scans[0].out<0>(), join4.in<0>());
        graph.connect(medium_scans[1].out<0>(), join4.in<1>());
        graph.connect(medium_scans[2].out<0>(), join4.in<2>());
        graph.connect(medium_scans[3].out<0>(), join4.in<3>());

        auto join2 = graph.add_node(Join2FeatureNode{});
        graph.connect(join4.out<0>(), join2.in<0>());
        graph.connect(join3.out<0>(), join2.in<1>());

        auto sink_state = std::make_shared<std::uint64_t>(0);
        auto sink = graph.add_node(FeatureSinkNode{sink_state});
        graph.connect(join2.out<0>(), sink.in<0>());
        graph.build();

        std::vector<LargeFrame> inputs(static_cast<std::size_t>(keys));
        for (int k = 0; k < keys; ++k) {
            for (std::size_t i = 0; i < large_frame_elements; ++i) {
                inputs[static_cast<std::size_t>(k)].data[i] =
                    static_cast<std::int32_t>(k * 31 + static_cast<int>(i));
            }
        }

        constexpr std::size_t frame_slots = 64;
        constexpr std::size_t medium_slots = 64;
        constexpr std::size_t feature_slots = 64;
        const auto make_regions = [] {
            return std::vector<LayoutRegionSpec>{
                LayoutRegionSpec{fluxel::memory::layout_of<LargeFrame>(), frame_slots},
                LayoutRegionSpec{fluxel::memory::layout_of<MediumFrame>(), medium_slots},
                LayoutRegionSpec{fluxel::memory::layout_of<Feature>(), feature_slots}};
        };

        Stats direct1;
        {
            std::vector<ComplexWork> work(1);
            auto fn = [&] { return direct_complex_chunk(inputs, 0, 1, work); };
            direct1 = measure(keys, warmup, repeat, fn);
            direct1.checksum = static_cast<std::int64_t>(fn());
        }

        Stats direct4;
        {
            auto fn = [&] {
                std::vector<std::thread> threads;
                std::vector<std::uint64_t> partial(4, 0);
                for (std::size_t t = 0; t < 4; ++t) {
                    threads.emplace_back([&, t] {
                        std::vector<ComplexWork> work(1);
                        partial[t] = direct_complex_chunk(inputs, t, 4, work);
                    });
                }
                for (std::thread& th : threads) {
                    th.join();
                }
                return partial[0] + partial[1] + partial[2] + partial[3];
            };
            direct4 = measure(keys, warmup, repeat, fn);
            direct4.checksum = static_cast<std::int64_t>(fn());
        }

        auto run_sched = [&](auto& bench) {
            auto fn = [&] {
                const std::uint64_t before = *sink_state;
                run_stream<LargeFrame>(bench, inputs);
                return *sink_state - before;
            };
            Stats stats = measure(keys, warmup, repeat, fn);
            stats.checksum = static_cast<std::int64_t>(fn());
            return stats;
        };
        const std::int64_t expected = direct1.checksum;

        Stats inline_sched;
        {
            SchedulerBench<InlineLane> bench(graph, make_regions(), frame_slots, 64, 1);
            inline_sched = run_sched(bench);
        }
        Stats cpu1;
        {
            SchedulerBench<fluxel::backend_cpu::CpuLane> bench(graph, make_regions(), frame_slots, 64, 1);
            cpu1 = run_sched(bench);
        }
        Stats cpu4;
        {
            SchedulerBench<fluxel::backend_cpu::CpuLane> bench(graph, make_regions(), frame_slots, 64, 4);
            cpu4 = run_sched(bench);
        }
        if (inline_sched.checksum != expected || cpu1.checksum != expected ||
            cpu4.checksum != expected || direct4.checksum != expected) {
            std::fprintf(stderr, "complex-stream checksum mismatch\n");
            std::exit(1);
        }

        const double payload_mb =
            static_cast<double>(keys) * static_cast<double>(sizeof(LargeFrame)) / (1024.0 * 1024.0);
        const auto mbps = [&](const Stats& s) {
            const double sec = s.median_ms / 1000.0;
            return sec > 0.0 ? payload_mb / sec : 0.0;
        };
        std::printf("\nComplex stream: 12 nodes, 2-level fanout/fanin, 64KB+16KB layouts, keys=%d\n",
                    keys);
        std::printf("%-28s %10s  %10s  %10s  %10s  %8s  %10s\n", "case", "direct(ms)",
                    "sched(ms)", "direct MB/s", "sched MB/s", "ratio", "sched ns/key");
        auto row = [&](const char* name, const Stats& d, const Stats& s) {
            const double ratio = d.median_ms > 0.0 ? s.median_ms / d.median_ms : 0.0;
            std::printf("%-28s %10.3f  %10.3f  %10.1f  %10.1f  %7.2fx  %10.1f\n", name,
                        d.median_ms, s.median_ms, mbps(d), mbps(s), ratio,
                        s.median_ms * 1e6 / static_cast<double>(keys));
        };
        row("1-thread vs inline", direct1, inline_sched);
        row("1-thread vs cpu-1w", direct1, cpu1);
        row("4-thread vs cpu-4w", direct4, cpu4);
        std::printf("direct 4-thread speedup vs 1-thread: %.2fx\n",
                    direct1.median_ms / direct4.median_ms);
        std::printf("sched 4w speedup vs sched 1w: %.2fx\n", cpu1.median_ms / cpu4.median_ms);
    }

    std::uint64_t direct_huge_chunk(const std::vector<HugeFrame>& inputs, std::size_t begin,
                                    std::size_t step, std::vector<HugeFrame>& buffers,
                                    bool copy_per_branch)
    {
        std::uint64_t total = 0;
        for (std::size_t i = begin; i < inputs.size(); i += step) {
            if (copy_per_branch) {
                for (int b = 0; b < huge_branches; ++b) {
                    copy_huge_frame(buffers[static_cast<std::size_t>(b)], inputs[i]);
                }
                for (int b = 0; b < huge_branches; ++b) {
                    total += scan_huge(buffers[static_cast<std::size_t>(b)],
                                       static_cast<std::uint64_t>(b + 1));
                }
            } else {
                copy_huge_frame(buffers[0], inputs[i]);
                for (int b = 0; b < huge_branches; ++b) {
                    total += scan_huge(buffers[0], static_cast<std::uint64_t>(b + 1));
                }
            }
        }
        direct_sink = static_cast<std::int64_t>(total);
        return total;
    }

    void bench_copy_vs_shared(int keys, int warmup, int repeat)
    {
        Graph graph;
        auto src = graph.source<HugeFrame>();
        std::vector<NodeHandle<HugeBranchNode>> branches;
        branches.reserve(huge_branches);
        for (int b = 0; b < huge_branches; ++b) {
            branches.push_back(
                graph.add_node(HugeBranchNode{static_cast<std::uint64_t>(b + 1)}));
            graph.connect(src, branches.back().in<0>());
        }
        auto join = graph.add_node(Join8HugeNode{});
        graph.connect(branches[0].out<0>(), join.in<0>());
        graph.connect(branches[1].out<0>(), join.in<1>());
        graph.connect(branches[2].out<0>(), join.in<2>());
        graph.connect(branches[3].out<0>(), join.in<3>());
        graph.connect(branches[4].out<0>(), join.in<4>());
        graph.connect(branches[5].out<0>(), join.in<5>());
        graph.connect(branches[6].out<0>(), join.in<6>());
        graph.connect(branches[7].out<0>(), join.in<7>());
        auto sink_state = std::make_shared<std::uint64_t>(0);
        auto sink = graph.add_node(HugeSinkNode{sink_state});
        graph.connect(join.out<0>(), sink.in<0>());
        graph.build();

        std::vector<HugeFrame> inputs(static_cast<std::size_t>(keys));
        for (int k = 0; k < keys; ++k) {
            for (std::size_t i = 0; i < huge_frame_elements; ++i) {
                inputs[static_cast<std::size_t>(k)].data[i] =
                    static_cast<std::int32_t>(k * 31 + static_cast<int>(i));
            }
        }

        constexpr std::size_t frame_slots = 16;
        constexpr std::size_t result_slots = 64;
        const auto make_regions = [] {
            return std::vector<LayoutRegionSpec>{
                LayoutRegionSpec{fluxel::memory::layout_of<HugeFrame>(), frame_slots},
                LayoutRegionSpec{fluxel::memory::layout_of<HugeResult>(), result_slots}};
        };

        Stats copy1;
        {
            std::vector<HugeFrame> buffers(huge_branches);
            auto fn = [&] { return direct_huge_chunk(inputs, 0, 1, buffers, true); };
            copy1 = measure(keys, warmup, repeat, fn);
            copy1.checksum = static_cast<std::int64_t>(fn());
        }
        Stats shared1;
        {
            std::vector<HugeFrame> buffers(1);
            auto fn = [&] { return direct_huge_chunk(inputs, 0, 1, buffers, false); };
            shared1 = measure(keys, warmup, repeat, fn);
            shared1.checksum = static_cast<std::int64_t>(fn());
        }

        auto run_mt_direct = [&](bool copy_per_branch) {
            auto fn = [&] {
                std::vector<std::thread> threads;
                std::vector<std::uint64_t> partial(4, 0);
                for (std::size_t t = 0; t < 4; ++t) {
                    threads.emplace_back([&, t] {
                        std::vector<HugeFrame> buffers(copy_per_branch ? huge_branches : 1);
                        partial[t] = direct_huge_chunk(inputs, t, 4, buffers, copy_per_branch);
                    });
                }
                for (std::thread& th : threads) {
                    th.join();
                }
                return partial[0] + partial[1] + partial[2] + partial[3];
            };
            Stats stats = measure(keys, warmup, repeat, fn);
            stats.checksum = static_cast<std::int64_t>(fn());
            return stats;
        };
        Stats copy4 = run_mt_direct(true);
        Stats shared4 = run_mt_direct(false);

        auto run_sched = [&](auto& bench) {
            auto fn = [&] {
                const std::uint64_t before = *sink_state;
                run_stream<HugeFrame>(bench, inputs);
                return *sink_state - before;
            };
            Stats stats = measure(keys, warmup, repeat, fn);
            stats.checksum = static_cast<std::int64_t>(fn());
            return stats;
        };
        Stats inline_sched;
        {
            SchedulerBench<InlineLane> bench(graph, make_regions(), frame_slots, 64, 1);
            inline_sched = run_sched(bench);
        }
        Stats cpu1;
        {
            SchedulerBench<fluxel::backend_cpu::CpuLane> bench(graph, make_regions(), frame_slots, 64,
                                                              1);
            cpu1 = run_sched(bench);
        }
        Stats cpu4;
        {
            SchedulerBench<fluxel::backend_cpu::CpuLane> bench(graph, make_regions(), frame_slots, 64,
                                                              4);
            cpu4 = run_sched(bench);
        }
        const std::int64_t expected = shared1.checksum;
        if (copy1.checksum != expected || copy4.checksum != expected ||
            shared4.checksum != expected || inline_sched.checksum != expected ||
            cpu1.checksum != expected || cpu4.checksum != expected) {
            std::fprintf(stderr, "copy-vs-shared checksum mismatch\n");
            std::exit(1);
        }

        const double payload_mb =
            static_cast<double>(keys) * static_cast<double>(sizeof(HugeFrame)) / (1024.0 * 1024.0);
        const auto mbps = [&](const Stats& st) {
            const double sec = st.median_ms / 1000.0;
            return sec > 0.0 ? payload_mb / sec : 0.0;
        };
        std::printf("\nCopy vs shared: 256KB/frame, 8 branches, keys=%d\n", keys);
        std::printf("per-key copies: copy-per-branch=%d x 256KB, shared=1 x 256KB\n",
                    huge_branches);
        std::printf("%-30s %10s  %10s  %10s  %10s  %8s  %10s\n", "case", "direct(ms)",
                    "sched(ms)", "direct MB/s", "sched MB/s", "ratio", "sched ns/key");
        auto row = [&](const char* name, const Stats& d, const Stats& st) {
            const double ratio = d.median_ms > 0.0 ? st.median_ms / d.median_ms : 0.0;
            std::printf("%-30s %10.3f  %10.3f  %10.1f  %10.1f  %7.2fx  %10.1f\n", name,
                        d.median_ms, st.median_ms, mbps(d), mbps(st), ratio,
                        st.median_ms * 1e6 / static_cast<double>(keys));
        };
        row("copy-1t vs sched inline", copy1, inline_sched);
        row("shared-1t vs sched inline", shared1, inline_sched);
        row("copy-1t vs sched cpu-1w", copy1, cpu1);
        row("shared-1t vs sched cpu-1w", shared1, cpu1);
        row("copy-4t vs sched cpu-4w", copy4, cpu4);
        row("shared-4t vs sched cpu-4w", shared4, cpu4);
        std::printf("direct copy-1t vs shared-1t: %.2fx slower\n",
                    copy1.median_ms / shared1.median_ms);
        std::printf("direct copy-4t vs shared-4t: %.2fx slower\n",
                    copy4.median_ms / shared4.median_ms);
        std::printf("sched cpu-4w vs direct copy-4t: %.2fx\n",
                    cpu4.median_ms / copy4.median_ms);
        std::printf("direct copy-1t ms: %.3f, shared-1t ms: %.3f, copy-4t ms: %.3f, shared-4t ms: "
                    "%.3f\n",
                    copy1.median_ms, shared1.median_ms, copy4.median_ms, shared4.median_ms);
    }

} // namespace

int main(int argc, char** argv)
{
    const bool large_only = argc > 1 && std::strcmp(argv[1], "large") == 0;
    const bool complex_only = argc > 1 && std::strcmp(argv[1], "complex") == 0;
    const bool copy_only = argc > 1 && std::strcmp(argv[1], "copy") == 0;
    if (!large_only && !complex_only && !copy_only) {
        std::printf("Fluxel scheduler benchmark (Release)\n");
        std::printf("%-28s %8s  %10s  %10s  %10s  %10s  %8s\n", "case", "keys", "direct(ms)",
                    "sched(ms)", "direct/ns", "sched/ns", "ratio");
        bench_chain<fluxel::backend_cpu::CpuLane>("chain-light cpu-1w", 8, 0, 5000, 1, 5);
        bench_chain<InlineLane>("chain-light inline", 8, 0, 5000, 1, 5);
        bench_chain<fluxel::backend_cpu::CpuLane>("chain-compute-256 cpu-1w", 8, 256, 1000, 1, 5);
        bench_chain<InlineLane>("chain-compute-256 inline", 8, 256, 1000, 1, 5);
        bench_chain<fluxel::backend_cpu::CpuLane>("chain-compute-4096 cpu-1w", 8, 4096, 500, 1, 5);
        bench_chain<fluxel::backend_cpu::CpuLane>("chain-compute-4096 cpu-4w", 8, 4096, 500, 1, 5, 4);
        bench_chain<fluxel::backend_cpu::CpuLane>("chain-compute-256 cpu-4w", 8, 256, 1000, 1, 5, 4);
        bench_fanout<fluxel::backend_cpu::CpuLane>("fanout-16 compute-64", 16, 64, 500, 1, 5);
        bench_fanout<InlineLane>("fanout-16 inline", 16, 64, 500, 1, 5);
    }
    if (!complex_only && !copy_only) {
        bench_large_stream(1000, 1, 5);
    }
    if (!large_only && !copy_only) {
        bench_complex_stream(1000, 1, 5);
    }
    if (!large_only && !complex_only) {
        bench_copy_vs_shared(300, 1, 5);
    }
    return 0;
}
