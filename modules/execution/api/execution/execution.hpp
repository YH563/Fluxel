// Execution 模块内部原语；不经门面暴露。 Internal execution primitives; not exposed via facade.
#pragma once

#include "buffer/buffer.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace fluxel::execution {

    using buffer::Slot;

    /// 单次执行 id；0 无效，由 JobPool 单调分配。 Job id; 0 invalid, allocated by JobPool.
    struct JobId
    {
        static constexpr std::uint64_t invalid_value = 0; ///< 无效值。 Invalid value.

        std::uint64_t value = invalid_value; ///< 执行实例编号。 Execution id.

        bool valid() const noexcept { return value != invalid_value; }

        bool operator==(const JobId&) const noexcept = default;
    };

    /// 计划内稠密端口下标，输入/输出各自从 0 起。 Dense port index; inputs/outputs start at 0.
    using PortIndex = std::uint32_t;

    /// 端口到槽位绑定；Job 持有槽位共享引用。 Port-to-slot binding; Job holds a shared slot ref.
    struct JobPortBinding
    {
        PortIndex port_index = 0; ///< 端口下标，须等于数组下标。 Port index = array index.
        Slot slot; ///< 绑定槽位；空句柄非法。 Bound slot; empty handle invalid.
    };

    /// Task 执行模式：同步返回 vs 异步提交。 Task mode: sync vs async submission.
    enum class ExecutionMode : std::uint8_t
    {
        Sync, ///< 函数返回即完成（CPU worker）。 Completes on return (CPU worker).
        AsyncSubmit ///< 仅提交；后端 event 完成（GPU stream）。 Submits; backend event completes.
    };

    /// 执行结果；AsyncSubmit 仅表示提交成功。 Result; AsyncSubmit means submission OK only.
    struct TaskResult
    {
        bool success = true; ///< 是否成功。 Success flag.
        std::string error;   ///< 失败原因，成功为空。 Failure reason; empty on success.

        static TaskResult ok() { return TaskResult{true, {}}; }
        static TaskResult fail(std::string message)
        {
            return TaskResult{false, std::move(message)};
        }
    };

    class Job;

    /// 内部擦除入口：投影 typed 端口后调用 callable。 Erased entry; projects ports, calls callable.
    using TaskFn = TaskResult (*)(Job& job, void* node_state);

    /// 节点执行描述；注册期创建，节点持有。 Node descriptor; created at registration, node-held.
    struct TaskDescriptor
    {
        TaskFn fn = nullptr;        ///< 擦除执行入口。 Erased execution entry.
        void* node_state = nullptr; ///< 节点持久状态/上下文。 Node persistent state/context.
        ExecutionMode mode = ExecutionMode::Sync; ///< 执行模式，须匹配 Lane。 Must match Lane.
    };

    /// Job 执行完成状态。 Job execution completion status.
    enum class CompletionStatus : std::uint8_t
    {
        Success, ///< 成功，可发布输出。 Success; publish outputs.
        Failed   ///< 失败，不发布并传播。 Failure; no outputs, propagate.
    };

    /// 执行侧完成结果；仅由 Completion::fire 写入一次。 Completion result; written once by fire.
    struct CompletionResult
    {
        CompletionStatus status = CompletionStatus::Failed; ///< 成功/失败。 Success/failure.
        std::string error; ///< 失败原因，仅失败写入。 Failure reason only.
        std::chrono::steady_clock::time_point started{};   ///< 开始时刻。 Start time.
        std::chrono::steady_clock::time_point completed{}; ///< 完成时刻。 Completion time.
    };

    /// 单次 Job 完成结果与一次性信号；不阻塞、不访问 Slot。 Per-Job result, one-shot signal; no
    /// blocking or Slot access.
    class Completion
    {
    public:
        /// 构造 Pending 状态。 Constructs Pending state.
        Completion() noexcept;
        ~Completion() = default;

        /// 禁止拷贝：地址稳定且一次性。 Non-copyable: stable address, one-shot.
        Completion(const Completion&) = delete;
        Completion& operator=(const Completion&) = delete;
        /// 禁止移动：执行侧持有裸指针。 Non-movable: execution side holds raw pointers.
        Completion(Completion&&) = delete;
        Completion& operator=(Completion&&) = delete;

        /// 写入结果并触发信号；已触发返回 false。 Writes result and fires; false if already fired.
        bool fire(CompletionResult result) noexcept;

        /// 是否已触发（acquire）；result() 随后有效。 Fired (acquire); result() valid afterwards.
        bool fired() const noexcept;

        /// 已触发结果；须 fired() 为 true 后调用。 Fired result; call only after fired() is true.
        const CompletionResult& result() const noexcept;

        /// 复位 Pending；清空结果并保留容量。 Resets Pending; clears result, keeps capacity.
        void reset() noexcept;

    private:
        static constexpr std::uint8_t state_pending = 0; ///< 等待 fire。 Waiting for fire.
        static constexpr std::uint8_t state_writing = 1; ///< 赢得 fire，写入。 Won fire; writing.
        static constexpr std::uint8_t state_fired = 2; ///< 结果可读。 Result readable.

        std::atomic<std::uint8_t> state_{state_pending}; ///< 一次性状态。 One-shot state.
        CompletionResult result_{};                      ///< 写入后可读。 Read after write.
    };

    /// Job 生命周期状态；终态不可迁移。 Job lifecycle state; terminal states immutable.
    enum class JobState : std::uint8_t
    {
        Ready,     ///< 绑定完成，等待 Lane。 Bound; waiting for Lane.
        Running,   ///< 已提交 Lane，未完成。 Submitted to Lane; not complete.
        Completed, ///< 成功，输出已发布。 Success; outputs published.
        Failed,    ///< 失败，输出未发布。 Failure; outputs unpublished.
        Canceled   ///< 未执行即取消，输出未发布。 Canceled before run; unpublished.
    };

    /// 是否为终态（Completed/Failed/Canceled）。 Whether terminal (Completed/Failed/Canceled).
    constexpr bool is_terminal(JobState state) noexcept
    {
        return state == JobState::Completed || state == JobState::Failed ||
               state == JobState::Canceled;
    }

    /// Job 观测时间戳；不影响语义。 Observed Job timestamps; not semantic.
    struct JobTiming
    {
        std::chrono::steady_clock::time_point created{};    ///< 绑定完成时刻。 Bound at.
        std::chrono::steady_clock::time_point dispatched{}; ///< 提交 Lane 时刻。 Dispatch time.
        std::chrono::steady_clock::time_point started{};    ///< 上报开始时刻。 Start time.
        std::chrono::steady_clock::time_point finished{};   ///< 终态时刻。 Finish time.
    };

    class CompletionSink
    {
    public:
        virtual ~CompletionSink() = default;
        /// 完成事件交给调度器；Job 须存活到调用结束。 Delivers completion; Job outlives call.
        virtual void notify(Job* job) noexcept = 0;
    };

    class JobPool;

    /// 节点级执行单元；地址稳定、不可拷贝移动。 Node-level unit; stable, non-copyable/movable.
    /// 端口稠密有序、禁 in-place；字段仅调度器写。 Dense ports, no in-place; scheduler fields only.
    class Job
    {
    public:
        /// 构造 Ready 实例，非法参数抛错。 Constructs Ready Job; throws on invalid input.
        Job(JobId id, const TaskDescriptor* task, std::uint64_t node_id,
            std::vector<JobPortBinding> inputs, std::vector<JobPortBinding> outputs,
            std::chrono::steady_clock::time_point created_at = {});
        /// 释放所有槽位引用。 Releases all slot references.
        ~Job();

        /// 禁止拷贝：需要稳定地址。 Non-copyable: stable address required.
        Job(const Job&) = delete;
        Job& operator=(const Job&) = delete;
        /// 禁止移动：关联依赖固定地址。 Non-movable: associations rely on fixed address.
        Job(Job&&) = delete;
        Job& operator=(Job&&) = delete;

        JobId id() const noexcept;
        const TaskDescriptor* task() const noexcept;
        std::uint64_t node_id() const noexcept;
        JobState state() const noexcept;
        std::span<const JobPortBinding> inputs() const noexcept;
        /// 可写输入绑定（内部适配层）。 Writable input bindings (internal adapter).
        std::span<JobPortBinding> inputs() noexcept;
        std::span<const JobPortBinding> outputs() const noexcept;
        /// 可写输出绑定（内部适配层）。 Writable output bindings (internal adapter).
        std::span<JobPortBinding> outputs() noexcept;
        /// 下标取输入绑定；越界返回 nullptr。 Input binding by index; nullptr out of range.
        const JobPortBinding* input(PortIndex port) const noexcept;
        /// 可写输出绑定；越界返回 nullptr。 Writable output binding; nullptr out of range.
        JobPortBinding* output(PortIndex port) noexcept;
        /// 下标取输出绑定；越界返回 nullptr。 Output binding by index; nullptr out of range.
        const JobPortBinding* output(PortIndex port) const noexcept;
        const JobTiming& timing() const noexcept;
        /// 失败/取消原因；其他状态为空。 Failure/cancel reason; empty otherwise.
        const std::string& error() const noexcept;
        /// 一次性完成信号。 One-shot completion signal.
        Completion& completion() noexcept;
        const Completion& completion() const noexcept;

        /// Ready→Running 并记派发时刻；非 Ready 抛错。 Ready->Running; throws unless Ready.
        void mark_running(std::chrono::steady_clock::time_point dispatched_at);
        /// Running→Completed 记时刻；非 Running 抛错。 Running->Completed; throws unless Running.
        void mark_completed(std::chrono::steady_clock::time_point started_at,
                            std::chrono::steady_clock::time_point finished_at);
        /// Running→Failed，记原因/时刻；非 Running 抛错。 Running->Failed; throws unless Running.
        void mark_failed(std::string error, std::chrono::steady_clock::time_point started_at,
                         std::chrono::steady_clock::time_point finished_at);
        /// Ready→Canceled，记原因/时刻；非 Ready 抛错。 Ready->Canceled; throws unless Ready.
        void mark_canceled(std::string reason, std::chrono::steady_clock::time_point canceled_at);

    private:
        friend class JobPool;

        /// 池化默认态：空绑定、无效 id、Ready。 Pooled default: empty bindings, invalid id, Ready.
        Job() noexcept;
        /// 池化复用：校验重置并保留容量；仅 JobPool。 Pooled reuse: validate/reset; JobPool only.
        void reset(JobId id, const TaskDescriptor* task, std::uint64_t node_id,
                   std::span<const JobPortBinding> inputs, std::span<const JobPortBinding> outputs,
                   std::chrono::steady_clock::time_point created_at);
        /// 释放槽位引用并恢复空闲态；仅 JobPool。 Releases slot refs; restores idle; JobPool only.
        void clear() noexcept;

        JobId id_{};
        const TaskDescriptor* task_ = nullptr;
        std::uint64_t node_id_ = 0;
        std::vector<JobPortBinding> inputs_;
        std::vector<JobPortBinding> outputs_;
        Completion completion_{};
        JobState state_ = JobState::Ready;
        JobTiming timing_{};
        std::string error_;
    };

    /// JobPool 统计快照，仅调度器线程无锁访问。 JobPool stats; scheduler-thread only, lock-free.
    struct JobPoolStats
    {
        std::size_t capacity = 0;           ///< 池容量上限。 Capacity limit.
        std::size_t in_use = 0;             ///< 当前借出数。 Acquired count.
        std::size_t peak_in_use = 0;        ///< in_use 峰值。 Peak in_use.
        std::uint64_t total_acquires = 0;   ///< acquire 次数。 Acquires.
        std::uint64_t total_releases = 0;   ///< release 次数。 Releases.
        std::uint64_t acquire_failures = 0; ///< 池满失败次数。 Full-pool failures.
    };

    /// 调度器独占的固定容量 Job 池与 JobId 分配。 Scheduler-only Job pool and JobId allocator.
    /// 池满返回 nullptr；release 仅终态、去重。 nullptr when full; terminal/dedup only.
    class JobPool
    {
    public:
        /// 构造固定容量池；容量为 0 或溢出抛错。 Fixed-capacity pool; throws on zero/overflow.
        explicit JobPool(std::size_t capacity);
        /// 销毁池；未归还槽位引用随数组释放。 Destroy pool; unreleased slot refs freed with array.
        ~JobPool();

        /// 禁止拷贝：独占固定存储与统计。 Non-copyable: owns fixed storage and stats.
        JobPool(const JobPool&) = delete;
        JobPool& operator=(const JobPool&) = delete;
        /// 禁止移动：借出的 Job* 指向固定数组。 Non-movable: Job* point into fixed array.
        JobPool(JobPool&&) = delete;
        JobPool& operator=(JobPool&&) = delete;

        /// 非阻塞获取并绑定；池满返回 nullptr 并计失败。 Non-blocking acquire; nullptr when full.
        Job* try_acquire(const TaskDescriptor* task, std::uint64_t node_id,
                         std::span<const JobPortBinding> inputs,
                         std::span<const JobPortBinding> outputs,
                         std::chrono::steady_clock::time_point created_at = {});

        /// 归还终态 Job；非法、重复、终态之外忽略。 Releases terminal Job only; others ignored.
        void release(Job* job) noexcept;

        /// 统计快照。 Stats snapshot.
        JobPoolStats stats() const noexcept;
        std::size_t capacity() const noexcept;
        std::size_t in_use() const noexcept;

    private:
        std::unique_ptr<Job[]> slots_;          ///< 固定 Job 数组。 Fixed Job array.
        std::vector<std::size_t> free_indices_; ///< 空闲下标栈（LIFO）。 Free index stack (LIFO).
        JobPoolStats stats_{};                  ///< 统计快照。 Stats snapshot.
        std::uint64_t next_job_id_ = 1;         ///< 下一个 JobId。 Next JobId.
    };

    /// Lane 标识，用于配置与统计。 Lane identifier for config and stats.
    using LaneId = std::uint32_t;

    /// Lane 执行资源类型。 Lane execution resource type.
    enum class LaneCapability : std::uint8_t
    {
        Cpu, ///< CPU 资源。 CPU resource.
        Cuda ///< CUDA/GPU 资源（后续 backend_cuda）。 CUDA/GPU (future backend_cuda).
    };

    /// 执行后端接口：提交 Job、管并发、报完成。 Execution backend: submit, concurrency, report.
    /// Lane 不拥有 Job；报一次，notify 后禁访。 No Jobs owned; report once; no access after notify.
    class Lane
    {
    public:
        /// 析构前应停止并 join 执行资源。 Stop/join resources before destruction.
        virtual ~Lane() = default;

        virtual LaneId id() const noexcept = 0;
        virtual LaneCapability capability() const noexcept = 0;
        /// 可并发 Job 数（CPU worker/CUDA stream）。 Concurrent Jobs (CPU workers/CUDA streams).
        virtual std::size_t execution_concurrency() const noexcept = 0;
        /// 已接受未完成上限，默认同并发数。 Accepted-unfinished limit; defaults to concurrency.
        virtual std::size_t admission_capacity() const noexcept { return execution_concurrency(); }
        /// 是否支持该执行模式。 Whether the mode is supported.
        virtual bool supports_mode(ExecutionMode mode) const noexcept = 0;
        /// 非阻塞接受 Job；失败返回 false 且不 fire。 Non-blocking submit; false without firing.
        virtual bool try_submit(Job* job) noexcept = 0;
        /// 关闭提交；已接受 Job 仍须完成上报。 Closes entry; accepted Jobs still complete/report.
        virtual void close() noexcept = 0;
        /// 等待已接受 Job 全部完成并通知 sink。 Waits for accepted Jobs to finish and notify sink.
        virtual void drain() = 0;
    };

} // namespace fluxel::execution
