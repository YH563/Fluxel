// Fluxel execution 模块内部执行原语；不通过用户门面暴露，供 runtime/scheduler 与内部测试使用。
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

    /** @brief 一次执行的数据流 join 身份。 */
    struct JobKey
    {
        std::uint64_t value = 0; ///< 应用层 key 值，如 window_id、frame_id。

        /** @brief 比较两个 key 的值。 */
        bool operator==(const JobKey&) const noexcept = default;
    };

    /** @brief 单次 Job 执行的唯一标识；0 保留为无效值，由 JobPool 单调分配。 */
    struct JobId
    {
        static constexpr std::uint64_t invalid_value = 0; ///< 无效 id 的保留值。

        std::uint64_t value = invalid_value; ///< 单调递增的执行实例编号。

        /** @brief 是否为有效 JobId。 */
        bool valid() const noexcept { return value != invalid_value; }

        /** @brief 比较两个 JobId。 */
        bool operator==(const JobId&) const noexcept = default;
    };

    /** @brief 节点计划内的稠密端口下标；输入与输出各自从 0 开始编号。 */
    using PortIndex = std::uint32_t;

    /** @brief 单个端口到槽位的绑定；Job 持有该槽位的一份共享引用。 */
    struct JobPortBinding
    {
        PortIndex port_index = 0; ///< 节点计划内的端口下标，必须等于所在数组下标。
        Slot slot;                ///< 该端口绑定的槽位句柄；空句柄非法。
    };

    /** @brief Task 执行模式：同步计算 vs 异步提交（供匹配执行后端）。 */
    enum class ExecutionMode : std::uint8_t
    {
        Sync, ///< 函数返回即执行完成（CPU worker 等）。
        AsyncSubmit ///< 函数只负责提交异步工作，真正完成由后端 event 决定（GPU stream 等）。
    };

    /** @brief Task 执行结果；AsyncSubmit 模式下表示提交是否成功，不代表异步执行已完成。 */
    struct TaskResult
    {
        bool success = true; ///< 是否成功。
        std::string error;   ///< 失败原因；成功时为空。

        /** @brief 构造成功结果。 */
        static TaskResult ok() { return TaskResult{true, {}}; }
        /** @brief 构造失败结果。 */
        static TaskResult fail(std::string message)
        {
            return TaskResult{false, std::move(message)};
        }
    };

    class Job;

    /** @brief 内部擦除执行入口：类型适配层把 Job 投影成 typed Inputs/Outputs 后调用节点 callable。
     */
    using TaskFn = TaskResult (*)(Job& job, void* node_state);

    /** @brief 节点执行描述；由注册期创建并由节点实例持有，不随 Job 创建。 */
    struct TaskDescriptor
    {
        TaskFn fn = nullptr;                      ///< 内部擦除执行入口。
        void* node_state = nullptr;               ///< 节点持久状态/callable 上下文。
        ExecutionMode mode = ExecutionMode::Sync; ///< 执行模式，需与目标 Lane 支持的模式匹配。
    };

    /** @brief 一次 Job 执行的完成状态。 */
    enum class CompletionStatus : std::uint8_t
    {
        Success, ///< 执行成功，调度器可发布输出。
        Failed   ///< 执行失败，调度器不发布输出并传播失败。
    };

    /** @brief 执行侧上报的完成结果；仅由 Completion::fire 写入一次。 */
    struct CompletionResult
    {
        CompletionStatus status = CompletionStatus::Failed; ///< 成功/失败。
        std::string error; ///< 失败原因；仅失败路径写入。
        std::chrono::steady_clock::time_point started{};   ///< 开始时刻，best-effort。
        std::chrono::steady_clock::time_point completed{}; ///< 真实完成观测时刻。
    };

    /**
     * @brief 一次 Job 执行的“真实完成结果信封 + 一次性信号”。
     *
     * 逻辑上属于单次 Job；Lane/worker 在执行真正完成时填写 CompletionResult 并调用
     * fire()，随后通过 CompletionSink 通知调度器。fired() 仅在结果写完并 release 置位后
     * 返回 true；重复 fire 返回 false 且不覆盖已写入的结果。Completion 不阻塞或执行调度
     * 逻辑，也不访问 Slot。
     */
    class Completion
    {
    public:
        /** @brief 构造 Pending 状态的 Completion。 */
        Completion() noexcept;
        /** @brief 销毁 Completion。 */
        ~Completion() = default;

        /** @brief 禁止拷贝：地址稳定且状态为一次性信号。 */
        Completion(const Completion&) = delete;
        Completion& operator=(const Completion&) = delete;
        /** @brief 禁止移动：执行侧持有指向本对象的裸指针。 */
        Completion(Completion&&) = delete;
        Completion& operator=(Completion&&) = delete;

        /**
         * @brief 写入完成结果并触发一次性完成信号。
         * @param result 执行侧填写的结果（状态、错误、起止时间）。
         * @return 本次调用成功触发返回 true；已被触发则返回 false 且忽略 result。
         */
        bool fire(CompletionResult result) noexcept;

        /** @brief 是否已触发（acquire 语义）；fired() 为 true 后 result() 有效。 */
        bool fired() const noexcept;

        /** @brief 返回已触发的完成结果；仅可在 fired() 为 true 后调用。 */
        const CompletionResult& result() const noexcept;

        /** @brief 复位为 Pending 并清空结果（保留字符串容量），供 Job 槽位复用。 */
        void reset() noexcept;

    private:
        static constexpr std::uint8_t state_pending = 0; ///< 等待执行侧 fire。
        static constexpr std::uint8_t state_writing = 1; ///< 已有线程赢得 fire，正在写结果。
        static constexpr std::uint8_t state_fired = 2; ///< 结果已写完并可读。

        std::atomic<std::uint8_t> state_{state_pending}; ///< 一次性的 Pending/Writing/Fired 状态。
        CompletionResult result_{}; ///< 结果；仅在写入完成后被读取。
    };

    /** @brief Job 生命周期状态；终态不可再迁移。 */
    enum class JobState : std::uint8_t
    {
        Ready,     ///< 输入输出已绑定，等待 Lane 接收。
        Running,   ///< 已提交给 Lane，尚未收到真实完成。
        Completed, ///< 已成功完成，输出已发布。
        Failed,    ///< 执行失败，输出未发布。
        Canceled   ///< 未进入执行即被取消，输出未发布。
    };

    /** @brief 判断状态是否为终态（Completed/Failed/Canceled）。 */
    constexpr bool is_terminal(JobState state) noexcept
    {
        return state == JobState::Completed || state == JobState::Failed ||
               state == JobState::Canceled;
    }

    /** @brief Job 的观测时间戳；由调度器在对应状态迁移点写入，不影响语义。 */
    struct JobTiming
    {
        std::chrono::steady_clock::time_point created{};    ///< Job 绑定完成的时刻。
        std::chrono::steady_clock::time_point dispatched{}; ///< 提交给 Lane 的时刻。
        std::chrono::steady_clock::time_point started{};    ///< Completion 上报的开始时刻。
        std::chrono::steady_clock::time_point finished{};   ///< 完成/失败/取消时刻。
    };

    class CompletionSink
    {
    public:
        /** @brief 析构 sink。 */
        virtual ~CompletionSink() = default;
        /**
         * @brief 在 Job 的 Completion 触发后把完成事件交给调度器。
         * @param job 已完成的 Job；调用方保证其生命周期覆盖处理前，且之后不再访问。
         */
        virtual void notify(Job* job) noexcept = 0;
    };

    class JobPool;

    /**
     * @brief 节点级 Job：某个 Node 在某个 key 上的一次执行，也是交给 Lane 的执行单元。
     *
     * Job 只持有本次执行的本地图数据绑定：key、任务描述、输入/输出 Slot 引用、状态、
     * 计时与一次性 Completion。不持有节点持久状态、Workspace、原始内存视图、调度器或
     * Lane 指针，不负责 join、派发、发布或回收时机决策。Job 对象地址必须稳定（禁止拷贝
     * 与移动），由调度器在收到 Completion 并处理完终态资源后才回收。
     *
     * 输入和输出端口绑定必须按 port_index 从 0 开始稠密有序；输出槽位之间不得重复，
     * 输出槽位不得与输入槽位重叠（v1 禁止 in-place）；输入槽位之间允许只读共享。
     *
     * 并发约定：状态、时间戳与错误信息只允许调度器线程写入；worker/Lane 只写输出 Slot
     * 数据与 Completion，不修改 Job 生命周期字段。
     */
    class Job
    {
    public:
        /**
         * @brief 构造并校验一次执行实例；初始状态为 Ready。
         * @param id 单调分配的执行实例 id，必须有效。
         * @param key 数据流 join 身份。
         * @param task 静态任务描述，必须非空且入口非空。
         * @param node_id 物理计划中的节点编号，用于统计/事件关联。
         * @param inputs 输入端口绑定，必须按 port_index 稠密有序。
         * @param outputs 输出端口绑定，必须按 port_index 稠密有序。
         * @param created_at Job 绑定完成时刻；默认值表示未记录。
         * @throws common::Error id/task 无效、端口下标不稠密、端口槽位为空、输出槽位重复、
         *         输出与输入槽位重叠。
         */
        Job(JobId id, JobKey key, const TaskDescriptor* task, std::uint64_t node_id,
            std::vector<JobPortBinding> inputs, std::vector<JobPortBinding> outputs,
            std::chrono::steady_clock::time_point created_at = {});
        /** @brief 销毁 Job，释放其持有的所有槽位引用。 */
        ~Job();

        /** @brief 禁止拷贝：调度器与队列持有稳定的 Job 地址。 */
        Job(const Job&) = delete;
        Job& operator=(const Job&) = delete;
        /** @brief 禁止移动：Job 内部槽位句柄与调度器关联依赖固定地址。 */
        Job(Job&&) = delete;
        Job& operator=(Job&&) = delete;

        /** @brief 返回执行实例 id。 */
        JobId id() const noexcept;
        /** @brief 返回数据流 join key。 */
        JobKey key() const noexcept;
        /** @brief 返回静态任务描述。 */
        const TaskDescriptor* task() const noexcept;
        /** @brief 返回所属节点编号。 */
        std::uint64_t node_id() const noexcept;
        /** @brief 返回当前状态。 */
        JobState state() const noexcept;
        /** @brief 返回输入端口绑定数组（按端口下标稠密排列）。 */
        std::span<const JobPortBinding> inputs() const noexcept;
        /** @brief 返回输入端口绑定数组（内部执行适配层使用）。 */
        std::span<JobPortBinding> inputs() noexcept;
        /** @brief 返回输出端口绑定数组（按端口下标稠密排列）。 */
        std::span<const JobPortBinding> outputs() const noexcept;
        /** @brief 返回输出端口绑定数组（内部执行适配层写入输出数据）。 */
        std::span<JobPortBinding> outputs() noexcept;
        /**
         * @brief 按下标查找输入端口绑定。
         * @param port 端口下标。
         * @return 找到返回绑定指针，越界返回 nullptr。
         */
        const JobPortBinding* input(PortIndex port) const noexcept;
        /** @brief 按下标查找可写输出端口绑定。 */
        JobPortBinding* output(PortIndex port) noexcept;
        /** @brief 按下标查找输出端口绑定。 */
        const JobPortBinding* output(PortIndex port) const noexcept;
        /** @brief 返回时间戳快照。 */
        const JobTiming& timing() const noexcept;
        /** @brief 返回失败或取消原因；非 Failed/Canceled 状态为空字符串。 */
        const std::string& error() const noexcept;
        /** @brief 返回本次执行的一次性完成信号。 */
        Completion& completion() noexcept;
        /** @brief 返回本次执行的一次性完成信号。 */
        const Completion& completion() const noexcept;

        /**
         * @brief 状态迁移 Ready → Running，并记录派发时刻。
         * @throws common::Error 当前状态不是 Ready。
         */
        void mark_running(std::chrono::steady_clock::time_point dispatched_at);
        /**
         * @brief 状态迁移 Running → Completed，并记录起止时刻。
         * @throws common::Error 当前状态不是 Running。
         */
        void mark_completed(std::chrono::steady_clock::time_point started_at,
                            std::chrono::steady_clock::time_point finished_at);
        /**
         * @brief 状态迁移 Running → Failed，记录原因与起止时刻。
         * @throws common::Error 当前状态不是 Running。
         */
        void mark_failed(std::string error, std::chrono::steady_clock::time_point started_at,
                         std::chrono::steady_clock::time_point finished_at);
        /**
         * @brief 状态迁移 Ready → Canceled，记录原因与时刻。
         * @throws common::Error 当前状态不是 Ready。
         */
        void mark_canceled(std::string reason, std::chrono::steady_clock::time_point canceled_at);

    private:
        friend class JobPool;

        /** @brief 池化默认构造：空绑定、id 无效、状态 Ready；仅 JobPool 使用。 */
        Job() noexcept;
        /**
         * @brief 池化复用：校验并覆盖绑定/状态/计时/错误，保留容器容量；仅 JobPool 使用。
         */
        void reset(JobId id, JobKey key, const TaskDescriptor* task, std::uint64_t node_id,
                   std::span<const JobPortBinding> inputs, std::span<const JobPortBinding> outputs,
                   std::chrono::steady_clock::time_point created_at);
        /** @brief 释放全部槽位引用并恢复为空闲初始形态（保留容器容量）；仅 JobPool 使用。 */
        void clear() noexcept;

        JobId id_{};                           ///< 执行实例 id。
        JobKey key_{};                         ///< 数据流 join key。
        const TaskDescriptor* task_ = nullptr; ///< 静态任务描述。
        std::uint64_t node_id_ = 0;            ///< 节点编号。
        std::vector<JobPortBinding> inputs_;   ///< 输入端口绑定。
        std::vector<JobPortBinding> outputs_;  ///< 输出端口绑定。
        Completion completion_{};              ///< 一次性完成信号。
        JobState state_ = JobState::Ready;     ///< 当前生命周期状态。
        JobTiming timing_{};                   ///< 观测时间戳。
        std::string error_;                    ///< 失败或取消原因。
    };

    /** @brief JobPool 的统计快照（仅调度器线程读写，无锁）。 */
    struct JobPoolStats
    {
        std::size_t capacity = 0;           ///< 池容量上限。
        std::size_t in_use = 0;             ///< 当前已借出未归还的 Job 数。
        std::size_t peak_in_use = 0;        ///< 历史峰值 in_use。
        std::uint64_t total_acquires = 0;   ///< 累计成功 acquire 次数。
        std::uint64_t total_releases = 0;   ///< 累计成功 release 次数。
        std::uint64_t acquire_failures = 0; ///< 池满导致的获取失败次数。
    };

    /**
     * @brief 调度器独占的固定容量 Job 槽位存储与 JobId 分配器。
     *
     * 构造期一次性分配 capacity 个 Job 槽位，地址在整个池生命周期内稳定；
     * try_acquire 复用空闲槽位并保留其 vector/string 容量；池满时非阻塞返回 nullptr。
     * release 要求 Job 已处于终态且调度器已完成输出发布/下游通知；重复归还会被忽略。
     * 析构前应确保所有 Job 已归还（in_use==0）。
     */
    class JobPool
    {
    public:
        /**
         * @brief 按固定容量构造 Job 存储池。
         * @param capacity 槽位数量，必须 > 0。
         * @throws common::Error capacity 为 0 或容量/对象大小溢出。
         */
        explicit JobPool(std::size_t capacity);
        /** @brief 销毁池；未归还 Job 的槽位引用随数组析构释放。 */
        ~JobPool();

        /** @brief 禁止拷贝：池独占固定存储与统计。 */
        JobPool(const JobPool&) = delete;
        JobPool& operator=(const JobPool&) = delete;
        /** @brief 禁止移动：已借出的 Job* 指向固定数组。 */
        JobPool(JobPool&&) = delete;
        JobPool& operator=(JobPool&&) = delete;

        /**
         * @brief 尝试获取一个空闲 Job 并绑定本次执行，非阻塞。
         * @param key 数据流 join 身份。
         * @param task 静态任务描述，必须非空且入口非空。
         * @param node_id 物理计划中的节点编号。
         * @param inputs 输入端口绑定，按 port_index 稠密有序。
         * @param outputs 输出端口绑定，按 port_index 稠密有序。
         * @param created_at Job 绑定完成时刻。
         * @return 成功返回地址稳定的 Job*（JobId 已分配）；池满返回 nullptr 并累计
         *         acquire_failures。
         * @throws common::Error 绑定校验失败；此时不消耗空闲槽位/JobId，统计不变。
         */
        Job* try_acquire(JobKey key, const TaskDescriptor* task, std::uint64_t node_id,
                         std::span<const JobPortBinding> inputs,
                         std::span<const JobPortBinding> outputs,
                         std::chrono::steady_clock::time_point created_at = {});

        /**
         * @brief 归还终态 Job：释放其槽位引用、重置内容并放回空闲栈。
         * @param job 本池借出的 Job 指针；nullptr、非本池指针、已归还或非终态时忽略。
         */
        void release(Job* job) noexcept;

        /** @brief 返回统计快照。 */
        JobPoolStats stats() const noexcept;
        /** @brief 返回池容量。 */
        std::size_t capacity() const noexcept;
        /** @brief 返回当前借出未归还的 Job 数。 */
        std::size_t in_use() const noexcept;

    private:
        std::unique_ptr<Job[]> slots_;          ///< 固定容量 Job 数组，地址稳定。
        std::vector<std::size_t> free_indices_; ///< 空闲槽位下标栈，LIFO 复用。
        JobPoolStats stats_{};                  ///< 统计快照。
        std::uint64_t next_job_id_ = 1;         ///< 下一个单调分配的 JobId。
    };

    /** @brief Lane 标识；由运行时配置分配与统计关联。 */
    using LaneId = std::uint32_t;

    /** @brief Lane 执行资源能力类型。 */
    enum class LaneCapability : std::uint8_t
    {
        Cpu, ///< CPU 执行资源。
        Cuda ///< CUDA/GPU 执行资源（后续 backend_cuda）。
    };

    /**
     * @brief 执行后端抽象接口：提交 Job、管理执行并发容量并上报真实完成。
     *
     * Job 就是交给 Lane 的执行单元。Lane 拥有执行上下文（线程池、
     * CUDA stream 池等），不拥有 Job/Slot；Job 生命周期由调度器保持到 Completion 被处理。
     * 所有成功接受的 Job 必须最终通过其 Completion（fire + CompletionSink::notify）恰好
     * 上报一次；Lane 在 notify 后不得继续访问 Job。
     */
    class Lane
    {
    public:
        /** @brief 析构 Lane；实现应先停止并 join 执行资源。 */
        virtual ~Lane() = default;

        /** @brief 返回 Lane 标识。 */
        virtual LaneId id() const noexcept = 0;
        /** @brief 返回 Lane 执行能力类型。 */
        virtual LaneCapability capability() const noexcept = 0;
        /** @brief 返回真正可同时执行的 Job 数量（CPU worker 数 / CUDA stream 数）。 */
        virtual std::size_t execution_concurrency() const noexcept = 0;
        /**
         * @brief 返回允许的已接受未完成 Job 上限。
         * @return 默认等于 execution_concurrency()；后端可放宽以支持内部排队深度。
         */
        virtual std::size_t admission_capacity() const noexcept { return execution_concurrency(); }
        /** @brief 是否支持指定的任务执行模式。 */
        virtual bool supports_mode(ExecutionMode mode) const noexcept = 0;
        /**
         * @brief 尝试接受一个 Job，非阻塞。
         * @param job 待执行 Job；Lane 借用指针，调度器保证其存活到完成后处理。
         * @return 成功接受返回 true；失败返回 false 且不得 fire 其 Completion。
         */
        virtual bool try_submit(Job* job) noexcept = 0;
        /** @brief 关闭提交入口；已接受的 Job 仍需完成并上报。 */
        virtual void close() noexcept = 0;
        /** @brief 等待所有已接受的 Job 完成（Completion 已 fire 并通知 sink）。 */
        virtual void drain() = 0;
    };

} // namespace fluxel::execution
