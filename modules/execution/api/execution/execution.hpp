// Fluxel execution 模块内部执行原语；不通过用户门面暴露，供 runtime/scheduler 与内部测试使用。
// Fluxel execution module internal execution primitives; not exposed through the user facade,
// used by runtime/scheduler and internal tests.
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

    /**
     * @brief 一次执行的数据流 join 身份。
     *        Data-flow join identity of one execution.
     */
    struct JobKey
    {
        std::uint64_t value = 0; ///< 应用层 key 值，如 window_id、frame_id。
                                 ///< Application key value, e.g. window_id, frame_id.

        /**
         * @brief 比较两个 key 的值。
         *        Compare the values of two keys.
         */
        bool operator==(const JobKey&) const noexcept = default;
    };

    /**
     * @brief 单次 Job 执行的唯一标识；0 保留为无效值，由 JobPool 单调分配。
     *        Unique identifier of a single Job execution; 0 is reserved as invalid and
     *        allocated monotonically by JobPool.
     */
    struct JobId
    {
        static constexpr std::uint64_t invalid_value = 0; ///< 无效 id 的保留值。
                                                          ///< Reserved value for an invalid id.

        std::uint64_t value = invalid_value; ///< 单调递增的执行实例编号。
                                             ///< Monotonically increasing execution id.

        /**
         * @brief 是否为有效 JobId。
         *        Whether this is a valid JobId.
         */
        bool valid() const noexcept { return value != invalid_value; }

        /**
         * @brief 比较两个 JobId。
         *        Compare two JobIds.
         */
        bool operator==(const JobId&) const noexcept = default;
    };

    /**
     * @brief 节点计划内的稠密端口下标；输入与输出各自从 0 开始编号。
     *        Dense port index within a node plan; inputs and outputs are each numbered from 0.
     */
    using PortIndex = std::uint32_t;

    /**
     * @brief 单个端口到槽位的绑定；Job 持有该槽位的一份共享引用。
     *        Binding from one port to a slot; Job holds a shared reference to that slot.
     */
    struct JobPortBinding
    {
        PortIndex port_index = 0; ///< 节点计划内的端口下标，必须等于所在数组下标。
                                  ///< Port index within the node plan; must equal its array index.
        Slot slot; ///< 该端口绑定的槽位句柄；空句柄非法。
                   ///< Slot handle bound to this port; an empty handle is invalid.
    };

    /**
     * @brief Task 执行模式：同步计算 vs 异步提交（供匹配执行后端）。
     *        Task execution mode: synchronous computation vs asynchronous submission
     *        (for matching the execution backend).
     */
    enum class ExecutionMode : std::uint8_t
    {
        Sync, ///< 函数返回即执行完成（CPU worker 等）。
              ///< Execution completes when the function returns (e.g. CPU worker).
        AsyncSubmit ///< 函数只负责提交异步工作，真正完成由后端 event 决定（GPU stream 等）。
                    ///< The function only submits async work; actual completion is decided
                    ///< by the backend event (e.g. GPU stream).
    };

    /**
     * @brief Task 执行结果；AsyncSubmit 模式下表示提交是否成功，不代表异步执行已完成。
     *        Task execution result; in AsyncSubmit mode it indicates whether submission
     *        succeeded, not whether asynchronous execution has completed.
     */
    struct TaskResult
    {
        bool success = true; ///< 是否成功。 Whether the operation succeeded.
        std::string error; ///< 失败原因；成功时为空。 Failure reason; empty on success.

        /**
         * @brief 构造成功结果。
         *        Construct a success result.
         */
        static TaskResult ok() { return TaskResult{true, {}}; }
        /**
         * @brief 构造失败结果。
         *        Construct a failure result.
         */
        static TaskResult fail(std::string message)
        {
            return TaskResult{false, std::move(message)};
        }
    };

    class Job;

    /**
     * @brief 内部擦除执行入口：类型适配层把 Job 投影成 typed Inputs/Outputs 后调用节点 callable。
     *        Internal type-erased execution entry: the type adapter projects the Job into
     *        typed Inputs/Outputs and then invokes the node callable.
     */
    using TaskFn = TaskResult (*)(Job& job, void* node_state);

    /**
     * @brief 节点执行描述；由注册期创建并由节点实例持有，不随 Job 创建。
     *        Node execution descriptor; created at registration time and held by the node
     *        instance, not created with each Job.
     */
    struct TaskDescriptor
    {
        TaskFn fn = nullptr;                      ///< 内部擦除执行入口。
                                                  ///< Internal type-erased execution entry.
        void* node_state = nullptr;               ///< 节点持久状态/callable 上下文。
                                                  ///< Node persistent state / callable context.
        ExecutionMode mode = ExecutionMode::Sync; ///< 执行模式，需与目标 Lane 支持的模式匹配。
                                                  ///< Execution mode; must match a mode supported
                                                  ///< by the target Lane.
    };

    /**
     * @brief 一次 Job 执行的完成状态。
     *        Completion status of a single Job execution.
     */
    enum class CompletionStatus : std::uint8_t
    {
        Success, ///< 执行成功，调度器可发布输出。
                 ///< Execution succeeded; the scheduler may publish outputs.
        Failed   ///< 执行失败，调度器不发布输出并传播失败。
                 ///< Execution failed; the scheduler does not publish outputs and propagates
                 ///< the failure.
    };

    /**
     * @brief 执行侧上报的完成结果；仅由 Completion::fire 写入一次。
     *        Completion result reported by the execution side; written once only by
     *        Completion::fire.
     */
    struct CompletionResult
    {
        CompletionStatus status = CompletionStatus::Failed; ///< 成功/失败。
                                                            ///< Success/failure.
        std::string error; ///< 失败原因；仅失败路径写入。
                           ///< Failure reason; written only on the failure path.
        std::chrono::steady_clock::time_point started{};   ///< 开始时刻，best-effort。
                                                           ///< Start time, best-effort.
        std::chrono::steady_clock::time_point completed{}; ///< 真实完成观测时刻。
                                                           ///< Observed actual completion time.
    };

    /**
     * @brief 一次 Job 执行的“真实完成结果信封 + 一次性信号”。
     *        "Actual completion result envelope + one-shot signal" for one Job execution.
     *
     * 逻辑上属于单次 Job；Lane/worker 在执行真正完成时填写 CompletionResult 并调用
     * fire()，随后通过 CompletionSink 通知调度器。fired() 仅在结果写完并 release 置位后
     * 返回 true；重复 fire 返回 false 且不覆盖已写入的结果。Completion 不阻塞或执行调度
     * 逻辑，也不访问 Slot。
     * Logically belongs to a single Job; the Lane/worker fills in CompletionResult when
     * execution actually completes and calls fire(), then notifies the scheduler through
     * CompletionSink. fired() returns true only after the result is written and the flag is
     * set with release semantics; a duplicate fire returns false and does not overwrite the
     * already written result. Completion does not block, perform scheduling logic, or access
     * Slots.
     */
    class Completion
    {
    public:
        /**
         * @brief 构造 Pending 状态的 Completion。
         *        Construct a Completion in the Pending state.
         */
        Completion() noexcept;
        /**
         * @brief 销毁 Completion。
         *        Destroy the Completion.
         */
        ~Completion() = default;

        /**
         * @brief 禁止拷贝：地址稳定且状态为一次性信号。
         *        Copying is disabled: the address must stay stable and the state is a
         *        one-shot signal.
         */
        Completion(const Completion&) = delete;
        Completion& operator=(const Completion&) = delete;
        /**
         * @brief 禁止移动：执行侧持有指向本对象的裸指针。
         *        Moving is disabled: the execution side holds a raw pointer to this object.
         */
        Completion(Completion&&) = delete;
        Completion& operator=(Completion&&) = delete;

        /**
         * @brief 写入完成结果并触发一次性完成信号。
         *        Write the completion result and trigger the one-shot completion signal.
         * @param result 执行侧填写的结果（状态、错误、起止时间）。
         *               Result filled in by the execution side (status, error, start/end time).
         * @return 本次调用成功触发返回 true；已被触发则返回 false 且忽略 result。
         *         Returns true if this call triggered the signal; returns false and ignores
         *         result if it was already triggered.
         */
        bool fire(CompletionResult result) noexcept;

        /**
         * @brief 是否已触发（acquire 语义）；fired() 为 true 后 result() 有效。
         *        Whether the signal has fired (acquire semantics); result() is valid after
         *        fired() returns true.
         */
        bool fired() const noexcept;

        /**
         * @brief 返回已触发的完成结果；仅可在 fired() 为 true 后调用。
         *        Return the fired completion result; may only be called after fired() is true.
         */
        const CompletionResult& result() const noexcept;

        /**
         * @brief 复位为 Pending 并清空结果（保留字符串容量），供 Job 槽位复用。
         *        Reset to Pending and clear the result (retaining string capacity) for Job
         *        slot reuse.
         */
        void reset() noexcept;

    private:
        static constexpr std::uint8_t state_pending = 0; ///< 等待执行侧 fire。 Waiting for fire.
        static constexpr std::uint8_t state_writing = 1; ///< 已有线程赢得 fire，正在写结果。
                                                         ///< A thread won fire; writing result.
        static constexpr std::uint8_t state_fired = 2; ///< 结果已写完并可读。
                                                       ///< Result written and readable.

        std::atomic<std::uint8_t> state_{state_pending}; ///< 一次性的 Pending/Writing/Fired 状态。
                                                         ///< One-shot Pending/Writing/Fired state.
        CompletionResult result_{}; ///< 结果；仅在写入完成后被读取。
                                    ///< Result; read only after the write completes.
    };

    /**
     * @brief Job 生命周期状态；终态不可再迁移。
     *        Job lifecycle state; terminal states cannot transition further.
     */
    enum class JobState : std::uint8_t
    {
        Ready,     ///< 输入输出已绑定，等待 Lane 接收。
                   ///< Inputs/outputs are bound; waiting for a Lane to accept.
        Running,   ///< 已提交给 Lane，尚未收到真实完成。
                   ///< Submitted to a Lane; actual completion has not been received yet.
        Completed, ///< 已成功完成，输出已发布。
                   ///< Completed successfully; outputs have been published.
        Failed,    ///< 执行失败，输出未发布。
                   ///< Execution failed; outputs have not been published.
        Canceled   ///< 未进入执行即被取消，输出未发布。
                   ///< Canceled before execution; outputs have not been published.
    };

    /**
     * @brief 判断状态是否为终态（Completed/Failed/Canceled）。
     *        Whether the state is terminal (Completed/Failed/Canceled).
     */
    constexpr bool is_terminal(JobState state) noexcept
    {
        return state == JobState::Completed || state == JobState::Failed ||
               state == JobState::Canceled;
    }

    /**
     * @brief Job 的观测时间戳；由调度器在对应状态迁移点写入，不影响语义。
     *        Observed timestamps of a Job; written by the scheduler at the corresponding state
     *        transitions and do not affect semantics.
     */
    struct JobTiming
    {
        std::chrono::steady_clock::time_point created{};    ///< Job 绑定完成的时刻。
                                                            ///< Time when Job binding completed.
        std::chrono::steady_clock::time_point dispatched{}; ///< 提交给 Lane 的时刻。
                                                            ///< Time when submitted to the Lane.
        std::chrono::steady_clock::time_point started{};    ///< Completion 上报的开始时刻。
                                                            ///< Start time reported by Completion.
        std::chrono::steady_clock::time_point finished{};   ///< 完成/失败/取消时刻。
                                                            ///< Completion/failure/cancel time.
    };

    class CompletionSink
    {
    public:
        /**
         * @brief 析构 sink。
         *        Destroy the sink.
         */
        virtual ~CompletionSink() = default;
        /**
         * @brief 在 Job 的 Completion 触发后把完成事件交给调度器。
         *        Deliver the completion event to the scheduler after the Job's Completion fires.
         * @param job 已完成的 Job；调用方保证其生命周期覆盖处理前，且之后不再访问。
         *            Completed Job; the caller guarantees its lifetime covers processing, and it
         *            is not accessed afterwards.
         */
        virtual void notify(Job* job) noexcept = 0;
    };

    class JobPool;

    /**
     * @brief 节点级 Job：某个 Node 在某个 key 上的一次执行，也是交给 Lane 的执行单元。
     *        Node-level Job: one execution of a Node for a key, and the execution unit handed
     *        to a Lane.
     *
     * Job 只持有本次执行的本地图数据绑定：key、任务描述、输入/输出 Slot 引用、状态、
     * 计时与一次性 Completion。不持有节点持久状态、Workspace Slot、原始内存视图、调度器或
     * Lane 指针，不负责 join、派发、发布或回收时机决策。Job 对象地址必须稳定（禁止拷贝
     * 与移动），由调度器在收到 Completion 并处理完终态资源后才回收。
     * Job holds only the local graph data bindings for this execution: key, task descriptor,
     * input/output Slot references, state, timing, and a one-shot Completion. It holds no
     * node persistent state, Workspace Slots, raw memory views, scheduler, or Lane pointers,
     * and makes no decisions about joining, dispatching, publishing, or reclamation timing.
     * A Job object's address must remain stable (copying and moving are disabled), and the
     * scheduler reclaims it only after receiving the Completion and finishing terminal
     * resource handling.
     *
     * 输入和输出端口绑定必须按 port_index 从 0 开始稠密有序；输出槽位之间不得重复，
     * 输出槽位不得与输入槽位重叠（v1 禁止 in-place）；输入槽位之间允许只读共享。
     * Input and output port bindings must be dense and ordered by port_index starting from 0;
     * output slots must not repeat, output slots must not overlap input slots (v1 forbids
     * in-place execution), and read-only sharing between input slots is allowed.
     *
     * 并发约定：状态、时间戳与错误信息只允许调度器线程写入；worker/Lane 只写输出 Slot
     * 数据与 Completion，不修改 Job 生命周期字段。
     * Concurrency contract: state, timestamps, and error messages may only be written by the
     * scheduler thread; workers/Lanes only write output Slot data and the Completion, and do
     * not modify Job lifecycle fields.
     */
    class Job
    {
    public:
        /**
         * @brief 构造并校验一次执行实例；初始状态为 Ready。
         *        Construct and validate an execution instance; initial state is Ready.
         * @param id 单调分配的执行实例 id，必须有效。
         *           Monotonically allocated execution instance id; must be valid.
         * @param key 数据流 join 身份。
         *            Data-flow join identity.
         * @param task 静态任务描述，必须非空且入口非空。
         *             Static task descriptor; must be non-null with a non-null entry.
         * @param node_id 物理计划中的节点编号，用于统计/事件关联。
         *                Node id in the physical plan, used for stats/event correlation.
         * @param inputs 输入端口绑定，必须按 port_index 稠密有序。
         *               Input port bindings; must be dense and ordered by port_index.
         * @param outputs 输出端口绑定，必须按 port_index 稠密有序。
         *                Output port bindings; must be dense and ordered by port_index.
         * @param created_at Job 绑定完成时刻；默认值表示未记录。
         *                   Time when Job binding completed; default means unrecorded.
         * @throws common::Error id/task 无效、端口下标不稠密、端口槽位为空、输出槽位重复、
         *         输出与输入槽位重叠。
         *         Throws if id/task is invalid, port indices are not dense, a port slot is empty,
         *         an output slot is duplicated, or an output slot overlaps an input slot.
         */
        Job(JobId id, JobKey key, const TaskDescriptor* task, std::uint64_t node_id,
            std::vector<JobPortBinding> inputs, std::vector<JobPortBinding> outputs,
            std::chrono::steady_clock::time_point created_at = {});
        /**
         * @brief 销毁 Job，释放其持有的所有槽位引用。
         *        Destroy the Job and release all slot references it holds.
         */
        ~Job();

        /**
         * @brief 禁止拷贝：调度器与队列持有稳定的 Job 地址。
         *        Copying is disabled: the scheduler and queues hold stable Job addresses.
         */
        Job(const Job&) = delete;
        Job& operator=(const Job&) = delete;
        /**
         * @brief 禁止移动：Job 内部槽位句柄与调度器关联依赖固定地址。
         *        Moving is disabled: internal slot handles and scheduler associations rely on
         *        a fixed address.
         */
        Job(Job&&) = delete;
        Job& operator=(Job&&) = delete;

        /**
         * @brief 返回执行实例 id。
         *        Return the execution instance id.
         */
        JobId id() const noexcept;
        /**
         * @brief 返回数据流 join key。
         *        Return the data-flow join key.
         */
        JobKey key() const noexcept;
        /**
         * @brief 返回静态任务描述。
         *        Return the static task descriptor.
         */
        const TaskDescriptor* task() const noexcept;
        /**
         * @brief 返回所属节点编号。
         *        Return the owning node id.
         */
        std::uint64_t node_id() const noexcept;
        /**
         * @brief 返回当前状态。
         *        Return the current state.
         */
        JobState state() const noexcept;
        /**
         * @brief 返回输入端口绑定数组（按端口下标稠密排列）。
         *        Return the input port binding array (dense by port index).
         */
        std::span<const JobPortBinding> inputs() const noexcept;
        /**
         * @brief 返回输入端口绑定数组（内部执行适配层使用）。
         *        Return the input port binding array (for the internal execution adapter).
         */
        std::span<JobPortBinding> inputs() noexcept;
        /**
         * @brief 返回输出端口绑定数组（按端口下标稠密排列）。
         *        Return the output port binding array (dense by port index).
         */
        std::span<const JobPortBinding> outputs() const noexcept;
        /**
         * @brief 返回输出端口绑定数组（内部执行适配层写入输出数据）。
         *        Return the output port binding array (for the internal execution adapter to
         *        write output data).
         */
        std::span<JobPortBinding> outputs() noexcept;
        /**
         * @brief 按下标查找输入端口绑定。
         *        Look up an input port binding by index.
         * @param port 端口下标。
         *             Port index.
         * @return 找到返回绑定指针，越界返回 nullptr。
         *         Returns the binding pointer if found, or nullptr if out of range.
         */
        const JobPortBinding* input(PortIndex port) const noexcept;
        /**
         * @brief 按下标查找可写输出端口绑定。
         *        Look up a writable output port binding by index.
         */
        JobPortBinding* output(PortIndex port) noexcept;
        /**
         * @brief 按下标查找输出端口绑定。
         *        Look up an output port binding by index.
         */
        const JobPortBinding* output(PortIndex port) const noexcept;
        /**
         * @brief 返回时间戳快照。
         *        Return the timestamp snapshot.
         */
        const JobTiming& timing() const noexcept;
        /**
         * @brief 返回失败或取消原因；非 Failed/Canceled 状态为空字符串。
         *        Return the failure or cancellation reason; empty unless Failed/Canceled.
         */
        const std::string& error() const noexcept;
        /**
         * @brief 返回本次执行的一次性完成信号。
         *        Return the one-shot completion signal for this execution.
         */
        Completion& completion() noexcept;
        /**
         * @brief 返回本次执行的一次性完成信号。
         *        Return the one-shot completion signal for this execution.
         */
        const Completion& completion() const noexcept;

        /**
         * @brief 状态迁移 Ready → Running，并记录派发时刻。
         *        Transition Ready -> Running and record the dispatch time.
         * @throws common::Error 当前状态不是 Ready。
         *         Throws if the current state is not Ready.
         */
        void mark_running(std::chrono::steady_clock::time_point dispatched_at);
        /**
         * @brief 状态迁移 Running → Completed，并记录起止时刻。
         *        Transition Running -> Completed and record the start/end times.
         * @throws common::Error 当前状态不是 Running。
         *         Throws if the current state is not Running.
         */
        void mark_completed(std::chrono::steady_clock::time_point started_at,
                            std::chrono::steady_clock::time_point finished_at);
        /**
         * @brief 状态迁移 Running → Failed，记录原因与起止时刻。
         *        Transition Running -> Failed and record the reason and start/end times.
         * @throws common::Error 当前状态不是 Running。
         *         Throws if the current state is not Running.
         */
        void mark_failed(std::string error, std::chrono::steady_clock::time_point started_at,
                         std::chrono::steady_clock::time_point finished_at);
        /**
         * @brief 状态迁移 Ready → Canceled，记录原因与时刻。
         *        Transition Ready -> Canceled and record the reason and time.
         * @throws common::Error 当前状态不是 Ready。
         *         Throws if the current state is not Ready.
         */
        void mark_canceled(std::string reason, std::chrono::steady_clock::time_point canceled_at);

    private:
        friend class JobPool;

        /**
         * @brief 池化默认构造：空绑定、id 无效、状态 Ready；仅 JobPool 使用。
         *        Pooled default constructor: empty bindings, invalid id, Ready state; JobPool
         *        only.
         */
        Job() noexcept;
        /**
         * @brief 池化复用：校验并覆盖绑定/状态/计时/错误，保留容器容量；仅 JobPool 使用。
         *        Pooled reuse: validate and overwrite bindings/state/timing/error while retaining
         *        container capacity; JobPool only.
         */
        void reset(JobId id, JobKey key, const TaskDescriptor* task, std::uint64_t node_id,
                   std::span<const JobPortBinding> inputs, std::span<const JobPortBinding> outputs,
                   std::chrono::steady_clock::time_point created_at);
        /**
         * @brief 释放全部槽位引用并恢复为空闲初始形态（保留容器容量）；仅 JobPool 使用。
         *        Release all slot references and restore the idle initial form (retaining
         *        container capacity); JobPool only.
         */
        void clear() noexcept;

        JobId id_{};                           ///< 执行实例 id。 Execution instance id.
        JobKey key_{};                         ///< 数据流 join key。 Data-flow join key.
        const TaskDescriptor* task_ = nullptr; ///< 静态任务描述。 Static task descriptor.
        std::uint64_t node_id_ = 0;            ///< 节点编号。 Node id.
        std::vector<JobPortBinding> inputs_;   ///< 输入端口绑定。 Input port bindings.
        std::vector<JobPortBinding> outputs_;  ///< 输出端口绑定。 Output port bindings.
        Completion completion_{};          ///< 一次性完成信号。 One-shot completion signal.
        JobState state_ = JobState::Ready; ///< 当前生命周期状态。 Current lifecycle state.
        JobTiming timing_{};               ///< 观测时间戳。 Observed timestamps.
        std::string error_;                ///< 失败或取消原因。 Failure or cancel reason.
    };

    /**
     * @brief JobPool 的统计快照（仅调度器线程读写，无锁）。
     *        Statistics snapshot of JobPool (scheduler-thread only, lock-free).
     */
    struct JobPoolStats
    {
        std::size_t capacity = 0;         ///< 池容量上限。 Pool capacity limit.
        std::size_t in_use = 0;           ///< 当前已借出未归还的 Job 数。
                                          ///< Jobs currently acquired and not yet released.
        std::size_t peak_in_use = 0;      ///< 历史峰值 in_use。 Historical peak of in_use.
        std::uint64_t total_acquires = 0; ///< 累计成功 acquire 次数。 Total successful acquires.
        std::uint64_t total_releases = 0; ///< 累计成功 release 次数。 Total successful releases.
        std::uint64_t acquire_failures = 0; ///< 池满导致的获取失败次数。
                                            ///< Acquire failures caused by a full pool.
    };

    /**
     * @brief 调度器独占的固定容量 Job 槽位存储与 JobId 分配器。
     *        Scheduler-exclusive fixed-capacity Job slot storage and JobId allocator.
     *
     * 构造期一次性分配 capacity 个 Job 槽位，地址在整个池生命周期内稳定；
     * try_acquire 复用空闲槽位并保留其 vector/string 容量；池满时非阻塞返回 nullptr。
     * release 要求 Job 已处于终态且调度器已完成输出发布/下游通知；重复归还会被忽略。
     * 析构前应确保所有 Job 已归还（in_use==0）。
     * Allocates capacity Job slots once at construction; addresses stay stable for the entire
     * pool lifetime. try_acquire reuses free slots and retains their vector/string capacity;
     * when the pool is full it returns nullptr without blocking. release requires the Job to
     * be terminal and the scheduler to have finished output publication/downstream
     * notification; duplicate releases are ignored. Ensure all Jobs are released before
     * destruction (in_use == 0).
     */
    class JobPool
    {
    public:
        /**
         * @brief 按固定容量构造 Job 存储池。
         *        Construct a Job storage pool with a fixed capacity.
         * @param capacity 槽位数量，必须 > 0。
         *                 Number of slots; must be > 0.
         * @throws common::Error capacity 为 0 或容量/对象大小溢出。
         *         Throws if capacity is 0 or capacity/object size overflows.
         */
        explicit JobPool(std::size_t capacity);
        /**
         * @brief 销毁池；未归还 Job 的槽位引用随数组析构释放。
         *        Destroy the pool; slot references of unreleased Jobs are released as the array
         *        is destroyed.
         */
        ~JobPool();

        /**
         * @brief 禁止拷贝：池独占固定存储与统计。
         *        Copying is disabled: the pool exclusively owns fixed storage and statistics.
         */
        JobPool(const JobPool&) = delete;
        JobPool& operator=(const JobPool&) = delete;
        /**
         * @brief 禁止移动：已借出的 Job* 指向固定数组。
         *        Moving is disabled: acquired Job* pointers point into a fixed array.
         */
        JobPool(JobPool&&) = delete;
        JobPool& operator=(JobPool&&) = delete;

        /**
         * @brief 尝试获取一个空闲 Job 并绑定本次执行，非阻塞。
         *        Try to acquire an idle Job and bind this execution, without blocking.
         * @param key 数据流 join 身份。
         *            Data-flow join identity.
         * @param task 静态任务描述，必须非空且入口非空。
         *             Static task descriptor; must be non-null with a non-null entry.
         * @param node_id 物理计划中的节点编号。
         *                Node id in the physical plan.
         * @param inputs 输入端口绑定，按 port_index 稠密有序。
         *               Input port bindings; dense and ordered by port_index.
         * @param outputs 输出端口绑定，按 port_index 稠密有序。
         *                Output port bindings; dense and ordered by port_index.
         * @param created_at Job 绑定完成时刻。
         *                   Time when Job binding completed.
         * @return 成功返回地址稳定的 Job*（JobId 已分配）；池满返回 nullptr 并累计
         *         acquire_failures。
         *         Returns a stable Job* on success (with a JobId allocated); returns nullptr
         *         when full and increments acquire_failures.
         * @throws common::Error 绑定校验失败；此时不消耗空闲槽位/JobId，统计不变。
         *         Throws if binding validation fails; no free slot/JobId is consumed and
         *         statistics remain unchanged.
         */
        Job* try_acquire(JobKey key, const TaskDescriptor* task, std::uint64_t node_id,
                         std::span<const JobPortBinding> inputs,
                         std::span<const JobPortBinding> outputs,
                         std::chrono::steady_clock::time_point created_at = {});

        /**
         * @brief 归还终态 Job：释放其槽位引用、重置内容并放回空闲栈。
         *        Release a terminal Job: release its slot references, reset its contents, and
         *        return it to the free stack.
         * @param job 本池借出的 Job 指针；nullptr、非本池指针、已归还或非终态时忽略。
         *            Job pointer acquired from this pool; ignored if nullptr, from another pool,
         *            already released, or not terminal.
         */
        void release(Job* job) noexcept;

        /**
         * @brief 返回统计快照。
         *        Return the statistics snapshot.
         */
        JobPoolStats stats() const noexcept;
        /**
         * @brief 返回池容量。
         *        Return the pool capacity.
         */
        std::size_t capacity() const noexcept;
        /**
         * @brief 返回当前借出未归还的 Job 数。
         *        Return the number of acquired, unreleased Jobs.
         */
        std::size_t in_use() const noexcept;

    private:
        std::unique_ptr<Job[]> slots_;          ///< 固定容量 Job 数组，地址稳定。
                                                ///< Fixed-capacity Job array with stable addresses.
        std::vector<std::size_t> free_indices_; ///< 空闲槽位下标栈，LIFO 复用。
                                                ///< Free slot index stack, reused LIFO.
        JobPoolStats stats_{};                  ///< 统计快照。 Statistics snapshot.
        std::uint64_t next_job_id_ = 1;         ///< 下一个单调分配的 JobId。
                                                ///< Next monotonically allocated JobId.
    };

    /**
     * @brief Lane 标识；由运行时配置分配与统计关联。
     *        Lane identifier; assigned by runtime configuration and used for statistics.
     */
    using LaneId = std::uint32_t;

    /**
     * @brief Lane 执行资源能力类型。
     *        Lane execution resource capability type.
     */
    enum class LaneCapability : std::uint8_t
    {
        Cpu, ///< CPU 执行资源。 CPU execution resource.
        Cuda ///< CUDA/GPU 执行资源（后续 backend_cuda）。
             ///< CUDA/GPU execution resource (future backend_cuda).
    };

    /**
     * @brief 执行后端抽象接口：提交 Job、管理执行并发容量并上报真实完成。
     *        Execution backend abstract interface: submit Jobs, manage execution concurrency
     *        capacity, and report actual completion.
     *
     * Job 就是交给 Lane 的执行单元。Lane 拥有执行上下文（线程池、
     * CUDA stream 池等），不拥有 Job/Slot；Job 生命周期由调度器保持到 Completion 被处理。
     * 所有成功接受的 Job 必须最终通过其 Completion（fire + CompletionSink::notify）恰好
     * 上报一次；Lane 在 notify 后不得继续访问 Job。
     * A Job is the execution unit handed to a Lane. A Lane owns execution context (thread
     * pool, CUDA stream pool, etc.) but does not own Jobs/Slots; the scheduler keeps each Job
     * alive until its Completion is processed. Every successfully accepted Job must eventually
     * report exactly once through its Completion (fire + CompletionSink::notify); a Lane must
     * not access the Job after notify.
     */
    class Lane
    {
    public:
        /**
         * @brief 析构 Lane；实现应先停止并 join 执行资源。
         *        Destroy the Lane; implementations should stop and join execution resources first.
         */
        virtual ~Lane() = default;

        /**
         * @brief 返回 Lane 标识。
         *        Return the Lane identifier.
         */
        virtual LaneId id() const noexcept = 0;
        /**
         * @brief 返回 Lane 执行能力类型。
         *        Return the Lane execution capability type.
         */
        virtual LaneCapability capability() const noexcept = 0;
        /**
         * @brief 返回真正可同时执行的 Job 数量（CPU worker 数 / CUDA stream 数）。
         *        Return the number of Jobs that can truly execute concurrently (CPU workers /
         *        CUDA streams).
         */
        virtual std::size_t execution_concurrency() const noexcept = 0;
        /**
         * @brief 返回允许的已接受未完成 Job 上限。
         *        Return the maximum number of accepted but unfinished Jobs.
         * @return 默认等于 execution_concurrency()；后端可放宽以支持内部排队深度。
         *         Defaults to execution_concurrency(); backends may relax it to support
         *         internal queue depth.
         */
        virtual std::size_t admission_capacity() const noexcept { return execution_concurrency(); }
        /**
         * @brief 是否支持指定的任务执行模式。
         *        Whether the specified task execution mode is supported.
         */
        virtual bool supports_mode(ExecutionMode mode) const noexcept = 0;
        /**
         * @brief 尝试接受一个 Job，非阻塞。
         *        Try to accept a Job without blocking.
         * @param job 待执行 Job；Lane 借用指针，调度器保证其存活到完成后处理。
         *            Job to execute; the Lane borrows the pointer and the scheduler keeps it
         *            alive until completion is processed.
         * @return 成功接受返回 true；失败返回 false 且不得 fire 其 Completion。
         *         Returns true if accepted; returns false on failure and must not fire its
         *         Completion.
         */
        virtual bool try_submit(Job* job) noexcept = 0;
        /**
         * @brief 关闭提交入口；已接受的 Job 仍需完成并上报。
         *        Close the submission entry; already accepted Jobs must still complete and
         *        report.
         */
        virtual void close() noexcept = 0;
        /**
         * @brief 等待所有已接受的 Job 完成（Completion 已 fire 并通知 sink）。
         *        Wait for all accepted Jobs to complete (Completion fired and sink notified).
         */
        virtual void drain() = 0;
    };

} // namespace fluxel::execution
