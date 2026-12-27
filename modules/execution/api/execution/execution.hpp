// Fluxel execution 模块内部执行原语；不通过用户门面暴露，供 runtime/scheduler 与内部测试使用。
#pragma once

#include "buffer/buffer.hpp"
#include "common/common.hpp"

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
     * Completion 由调度器在派发时创建/持有（通常嵌在调度器的 dispatch record 中），
     * Lane/worker 只借用指针：执行真正完成时填写 CompletionResult 并调用 fire()，
     * 随后通过 CompletionSink 通知调度器。fired() 仅在结果写完并 release 置位后
     * 返回 true；重复 fire 返回 false 且不覆盖已写入的结果。Completion 不持有
     * Job/Slot，也不阻塞或执行调度逻辑。
     *
     * 生命周期：调度器必须保持对象存活且地址稳定，直到收到通知并处理完该完成事件；
     * 处理完、确认没有执行侧仍持有指针后，才能调用 reset() 复用到下一次派发。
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
         *
         * 线程安全：可在任意执行线程调用；只有第一个调用者写入结果并置位，
         * 其余并发/后续调用返回 false。
         */
        bool fire(CompletionResult result) noexcept;

        /** @brief 是否已触发（acquire 语义）；fired() 为 true 后 result() 有效。 */
        bool fired() const noexcept;

        /** @brief 返回已触发的完成结果；仅可在 fired() 为 true 后调用。 */
        const CompletionResult& result() const noexcept;

        /**
         * @brief 复位为 Pending 并清空结果（保留字符串容量），供调度器回收复用。
         *
         * 仅允许调度器在确认该 Completion 的完成事件已处理且无执行侧仍持有指针时调用。
         */
        void reset() noexcept;

    private:
        static constexpr std::uint8_t state_pending = 0; ///< 等待执行侧 fire。
        static constexpr std::uint8_t state_writing = 1; ///< 已有线程赢得 fire，正在写结果。
        static constexpr std::uint8_t state_fired = 2; ///< 结果已写完并可读。

        std::atomic<std::uint8_t> state_{state_pending}; ///< 一次性的 Pending/Writing/Fired 状态。
        CompletionResult result_{}; ///< 结果；仅在写入完成后被读取。
    };

    /**
     * @brief 完成通知接口：执行侧在 Completion::fire 后把完成事件交给调度器。
     *
     * 实现必须线程安全、非阻塞且 noexcept；典型实现是调度器的 inbox/事件队列。
     * Completion 本身不认识调度器，只由 Lane/执行器持有该 sink 并在 fire 后调用。
     */
    class CompletionSink
    {
    public:
        /** @brief 析构 sink。 */
        virtual ~CompletionSink() = default;
        /**
         * @brief 通知调度器某个 Completion 已触发。
         * @param completion 已 fire 的 Completion 指针；调用方保证其生命周期覆盖处理前。
         */
        virtual void notify(Completion* completion) noexcept = 0;
    };

    /**
     * @brief 一次执行的数据流 join 身份。
     *
     * 同一逻辑快照的多个输入共享同一 key；任何 64 位值（包含 0）均为合法 key。
     */
    struct JobKey
    {
        std::uint64_t value = 0; ///< 应用层 key 值，如 window_id、frame_id。

        /** @brief 比较两个 key 的值。 */
        bool operator==(const JobKey&) const noexcept = default;
    };

    /** @brief 单次 Job 执行的唯一标识；0 保留为无效值，由调度器单调分配。 */
    struct JobId
    {
        static constexpr std::uint64_t invalid_value = 0; ///< 无效 id 的保留值。

        std::uint64_t value = invalid_value; ///< 单调递增的执行实例编号。

        /** @brief 是否为有效 JobId。 */
        bool valid() const noexcept { return value != invalid_value; }

        /** @brief 比较两个 JobId。 */
        bool operator==(const JobId&) const noexcept = default;
    };

    /** @brief Job 生命周期状态；终态不可再迁移。 */
    enum class JobState : std::uint8_t
    {
        Queued,    ///< 输入输出已绑定，等待派发。
        Running,   ///< 已提交给 Lane，尚未收到真实完成。
        Completed, ///< 已成功完成，输出已发布。
        Failed,    ///< 执行失败，输出未发布。
        Dropped    ///< 排队阶段被丢弃，输出未发布。
    };

    /** @brief 判断状态是否为终态（Completed/Failed/Dropped）。 */
    constexpr bool is_terminal(JobState state) noexcept
    {
        return state == JobState::Completed || state == JobState::Failed ||
               state == JobState::Dropped;
    }

    /** @brief Job 的观测时间戳；由调度器在对应状态迁移点写入，不影响语义。 */
    struct JobTiming
    {
        std::chrono::steady_clock::time_point enqueued{};   ///< 入队时刻。
        std::chrono::steady_clock::time_point dispatched{}; ///< 提交给 Lane 的时刻。
        std::chrono::steady_clock::time_point started{};    ///< Completion 上报的开始时刻。
        std::chrono::steady_clock::time_point completed{};  ///< Completion 上报的完成时刻。
    };

    /** @brief 节点计划内的稠密端口下标；输入与输出各自从 0 开始编号。 */
    using PortIndex = std::uint32_t;

    /** @brief 单个端口到槽位的绑定；Job 持有该槽位的一份共享引用。 */
    struct JobPortBinding
    {
        PortIndex port_index = 0; ///< 节点计划内的端口下标，必须等于所在数组下标。
        Slot slot;                ///< 该端口绑定的槽位句柄；空句柄非法。
    };

    class JobPool;

    /**
     * @brief 节点级 Job：绑定某个 key 的一次执行的数据与状态。
     *
     * Job 是调度器独占的被动执行对象：只持有自身局部数据（key、输入/输出/workspace
     * 的 Slot 引用、状态、计时与错误信息），不持有调度器/Lane/SlotPool/计划等外部指针，
     * 不负责同 key join、派发、发布或释放时机决策。Job 对象地址必须稳定（禁止拷贝与移动），
     * 由调度器在收到 Completion 并处理完终态资源后才回收。
     *
     * 输入和输出端口绑定必须按 port_index 从 0 开始稠密有序；输出槽位之间不得重复，
     * 输出槽位不得与输入或 workspace 槽位重叠（v1 禁止 in-place），workspace 不得与
     * 输入槽位重叠；输入槽位之间允许只读共享同一物理槽位。
     *
     * 并发约定：状态、时间戳与错误信息只允许调度器线程写入（mark_* 接口仅供运行时
     * 调度器调用）；worker/Lane 只读取 Job 槽位切出的数据视图，不访问 Job 本身。
     */
    class Job
    {
    public:
        /**
         * @brief 构造并校验一次执行实例；初始状态为 Queued。
         * @param id 单调分配的执行实例 id，必须有效。
         * @param key 数据流 join 身份。
         * @param node_id 物理计划中的节点编号，用于统计/事件关联。
         * @param inputs 输入端口绑定，必须按 port_index 稠密有序。
         * @param outputs 输出端口绑定，必须按 port_index 稠密有序。
         * @param workspace 可选私有工作区槽位；空句柄表示无 workspace。
         * @param enqueued_at 入队时刻；默认值表示未记录。
         * @throws common::Error id 无效、端口下标不稠密、端口槽位为空、输出槽位重复、
         *         输出与输入/workspace 槽位重叠或 workspace 与输入槽位重叠。
         */
        Job(JobId id, JobKey key, std::uint64_t node_id, std::vector<JobPortBinding> inputs,
            std::vector<JobPortBinding> outputs, Slot workspace = Slot(),
            std::chrono::steady_clock::time_point enqueued_at = {});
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
        /** @brief 返回所属节点编号。 */
        std::uint64_t node_id() const noexcept;
        /** @brief 返回当前状态。 */
        JobState state() const noexcept;
        /** @brief 返回输入端口绑定数组（按端口下标稠密排列）。 */
        std::span<const JobPortBinding> inputs() const noexcept;
        /** @brief 返回输出端口绑定数组（按端口下标稠密排列）。 */
        std::span<const JobPortBinding> outputs() const noexcept;
        /**
         * @brief 按下标查找输入端口绑定。
         * @param port 端口下标。
         * @return 找到返回绑定指针，越界返回 nullptr。
         */
        const JobPortBinding* input(PortIndex port) const noexcept;
        /**
         * @brief 按下标查找输出端口绑定。
         * @param port 端口下标。
         * @return 找到返回绑定指针，越界返回 nullptr。
         */
        const JobPortBinding* output(PortIndex port) const noexcept;
        /** @brief 返回私有 workspace 槽位；无 workspace 时为空句柄。 */
        const Slot& workspace() const noexcept;
        /** @brief 返回时间戳快照。 */
        const JobTiming& timing() const noexcept;
        /** @brief 返回失败或丢弃原因；非 Failed/Dropped 状态为空字符串。 */
        const std::string& error() const noexcept;

        /**
         * @brief 状态迁移 Queued → Running，并记录派发时刻。
         * @param dispatched_at 提交给 Lane 的时刻。
         * @throws common::Error 当前状态不是 Queued。
         *
         * 仅允许运行时调度器在状态单写者线程调用。
         */
        void mark_running(std::chrono::steady_clock::time_point dispatched_at);
        /**
         * @brief 状态迁移 Running → Completed，并记录起止时刻。
         * @param started_at Completion 上报的开始时刻。
         * @param completed_at Completion 上报的完成时刻。
         * @throws common::Error 当前状态不是 Running。
         *
         * 仅允许运行时调度器在状态单写者线程调用；成功终态不可再迁移。
         */
        void mark_completed(std::chrono::steady_clock::time_point started_at,
                            std::chrono::steady_clock::time_point completed_at);
        /**
         * @brief 状态迁移 Running → Failed，记录原因与起止时刻。
         * @param error 失败原因。
         * @param started_at Completion 上报的开始时刻。
         * @param completed_at Completion 上报的完成时刻。
         * @throws common::Error 当前状态不是 Running。
         *
         * 仅允许运行时调度器在状态单写者线程调用；失败终态不可再迁移。
         */
        void mark_failed(std::string error, std::chrono::steady_clock::time_point started_at,
                         std::chrono::steady_clock::time_point completed_at);
        /**
         * @brief 状态迁移 Queued → Dropped，记录原因与丢弃时刻。
         * @param reason 丢弃原因（如队列策略或容量不足）。
         * @param dropped_at 丢弃时刻。
         * @throws common::Error 当前状态不是 Queued。
         *
         * 仅允许运行时调度器在状态单写者线程调用；丢弃终态不可再迁移。
         */
        void mark_dropped(std::string reason, std::chrono::steady_clock::time_point dropped_at);

    private:
        friend class JobPool;

        /** @brief 池化默认构造：空绑定、id 无效、状态 Queued；仅 JobPool 使用。 */
        Job() noexcept;
        /**
         * @brief 池化复用：校验并覆盖绑定/状态/计时/错误，保留容器容量；仅 JobPool 使用。
         * @param id 新分配的 JobId，必须有效。
         * @param key 数据流 join 身份。
         * @param node_id 节点编号。
         * @param inputs 新的输入端口绑定，必须按 port_index 稠密有序。
         * @param outputs 新的输出端口绑定，必须按 port_index 稠密有序。
         * @param workspace 新的可选私有工作区槽位。
         * @param enqueued_at 入队时刻。
         * @throws common::Error 绑定校验失败（与公开构造函数相同的规则）。
         */
        void reset(JobId id, JobKey key, std::uint64_t node_id,
                   std::span<const JobPortBinding> inputs, std::span<const JobPortBinding> outputs,
                   Slot workspace, std::chrono::steady_clock::time_point enqueued_at);
        /** @brief 释放全部槽位引用并恢复为空闲初始形态（保留容器容量）；仅 JobPool 使用。 */
        void clear() noexcept;

        JobId id_{};                          ///< 执行实例 id。
        JobKey key_{};                        ///< 数据流 join key。
        std::uint64_t node_id_ = 0;           ///< 节点编号。
        std::vector<JobPortBinding> inputs_;  ///< 输入端口绑定。
        std::vector<JobPortBinding> outputs_; ///< 输出端口绑定。
        Slot workspace_;                      ///< 可选私有工作区。
        JobState state_ = JobState::Queued;   ///< 当前生命周期状态。
        JobTiming timing_{};                  ///< 观测时间戳。
        std::string error_;                   ///< 失败或丢弃原因。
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
     * @brief 调度器独占的 Job 存储池与 JobId 分配器。
     *
     * 构造期一次性分配 capacity 个 Job 槽位，地址在整个池生命周期内稳定；
     * try_acquire 复用空闲槽位并保留其 vector/string 容量，稳态不产生堆分配；
     * 池满时非阻塞返回 nullptr（丢弃/阻塞策略属于上层 JobQueue，不在本类实现）。
     *
     * 线程约定：本类不是线程安全的，只能在调度器的单写者线程上使用（与 Job 状态
     * 迁移同一线程）。release 要求 Job 已处于终态且调度器已完成输出发布/下游通知；
     * 重复归还会被忽略。析构前应确保所有 Job 已归还（in_use==0）。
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
         * @param node_id 节点编号。
         * @param inputs 输入端口绑定，按 port_index 稠密有序。
         * @param outputs 输出端口绑定，按 port_index 稠密有序。
         * @param workspace 可选私有工作区槽位。
         * @param enqueued_at 入队时刻。
         * @return 成功返回地址稳定的 Job*（JobId 已分配）；池满返回 nullptr 并累计
         *         acquire_failures。
         * @throws common::Error 绑定校验失败；此时不消耗空闲槽位/JobId，统计不变。
         */
        Job* try_acquire(JobKey key, std::uint64_t node_id, std::span<const JobPortBinding> inputs,
                         std::span<const JobPortBinding> outputs, Slot workspace = Slot(),
                         std::chrono::steady_clock::time_point enqueued_at = {});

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

    /** @brief 提交队列满时的溢出策略（复用 common::DropPolicy）。 */
    using DropPolicy = common::DropPolicy;

    /**
     * @brief 进入运行时前的一份待处理工作描述（轻量值类型）。
     *
     * Submission 还不属于任何 Job：没有 JobId、状态机或输出/workspace 绑定，
     * 只携带 join key、目标入口节点和已填充的输入槽位；被丢弃时只需释放 input 引用。
     */
    struct JobSubmission
    {
        JobKey key;                ///< 数据流 join 身份。
        std::uint64_t node_id = 0; ///< 目标入口节点编号。
        Slot input;                ///< 已填充的输入槽位（共享引用）。
        std::chrono::steady_clock::time_point enqueued_at{}; ///< 入队时刻；由队列在受理时打点。
    };

    /** @brief 入队结果：是否被接受，以及 DropOldest 淘汰的旧条目。 */
    struct PushOutcome
    {
        bool accepted = false;              ///< 新条目是否成功进入队列。
        bool evicted = false;               ///< 是否淘汰了旧条目（仅 DropOldest）。
        JobSubmission evicted_submission{}; ///< evicted 为 true 时有效的被淘汰条目。
    };

    /** @brief BoundedJobQueue 的统计快照（锁内复制）。 */
    struct JobQueueStats
    {
        std::size_t capacity = 0;         ///< 队列容量上限。
        std::size_t depth = 0;            ///< 当前队列深度。
        std::size_t peak_depth = 0;       ///< 历史峰值深度。
        std::uint64_t total_pushes = 0;   ///< 成功进入队列的次数。
        std::uint64_t total_pops = 0;     ///< 出队次数。
        std::uint64_t dropped_newest = 0; ///< DropNewest 拒绝新条目的次数。
        std::uint64_t dropped_oldest = 0; ///< DropOldest 淘汰旧条目的次数。
        std::uint64_t blocked_pushes = 0; ///< Block 策略下实际进入等待的提交次数。
        std::uint64_t total_wait_ns = 0; ///< 条目从入队到出队的累计等待时间（纳秒）。
        std::uint64_t max_wait_ns = 0; ///< 单条目最大等待时间（纳秒）。
    };

    /**
     * @brief 有界提交队列：多生产者单消费者的准入/过载策略层。
     *
     * 内部委托 common::BoundedQueue<JobSubmission>；线程安全（多生产者并发 push，
     * 单调度器线程 try_pop）。队列不解释 Job 状态、不访问 SlotPool/JobPool；
     * 被拒绝或被淘汰的 Submission 由调用方处理（析构即释放其 Slot 引用）。
     */
    class BoundedJobQueue
    {
    public:
        /**
         * @brief 构造固定容量的有界提交队列。
         * @param capacity 队列容量上限，必须 > 0。
         * @param policy 队列满时的溢出策略。
         * @throws common::Error capacity 为 0 或容量/元素大小溢出。
         */
        BoundedJobQueue(std::size_t capacity, DropPolicy policy);
        /** @brief 销毁队列并释放仍未出队的 Submission 所持有的槽位引用。 */
        ~BoundedJobQueue();

        /** @brief 禁止拷贝：队列独占同步状态与环形缓冲。 */
        BoundedJobQueue(const BoundedJobQueue&) = delete;
        BoundedJobQueue& operator=(const BoundedJobQueue&) = delete;
        /** @brief 禁止移动：内部互斥量/条件变量与等待者绑定。 */
        BoundedJobQueue(BoundedJobQueue&&) = delete;
        BoundedJobQueue& operator=(BoundedJobQueue&&) = delete;

        /**
         * @brief 按策略入队；Block 策略下队列满时可能阻塞当前线程。
         * @param submission 待入队工作；被接受/淘汰时移走，被拒绝时保持原样。
         * @return 入队结果；被拒绝表示未进入队列且 submission 仍归调用方。
         */
        PushOutcome push(JobSubmission&& submission);
        /**
         * @brief 非阻塞入队：即使 policy==Block，队列满也立即返回拒绝。
         * @param submission 待入队工作；规则同 push。
         * @return 入队结果。
         */
        PushOutcome try_push(JobSubmission&& submission);
        /**
         * @brief Block 策略带超时的入队；DropNewest/DropOldest 行为与 push 相同且不等待。
         * @param submission 待入队工作；被接受/淘汰时移走，被拒绝时保持原样。
         * @param timeout 最大等待时间；超时或队列关闭返回拒绝。
         * @return 入队结果。
         */
        PushOutcome push_for(JobSubmission&& submission,
                             std::chrono::steady_clock::duration timeout);

        /**
         * @brief 非阻塞出队（调度器事件循环使用）。
         * @param out 成功时接收移出的 Submission。
         * @return 队列为空返回 false；否则返回 true。
         */
        bool try_pop(JobSubmission& out) noexcept;
        /**
         * @brief 等待出队（独立消费者使用）；队列关闭且排空后返回 false。
         * @param out 成功时接收移出的 Submission。
         * @param timeout 最大等待时间。
         * @return 成功出队返回 true；超时或关闭且空返回 false。
         */
        bool pop_for(JobSubmission& out, std::chrono::steady_clock::duration timeout);

        /** @brief 关闭队列：拒绝后续入队，唤醒所有等待者；已入队条目仍可 try_pop 排空。 */
        void close() noexcept;

        /** @brief 返回统计快照。 */
        JobQueueStats stats() const noexcept;
        /** @brief 返回当前队列深度。 */
        std::size_t size() const noexcept;
        /** @brief 返回队列容量。 */
        std::size_t capacity() const noexcept;
        /** @brief 队列是否已关闭。 */
        bool closed() const noexcept;

    private:
        std::unique_ptr<common::BoundedQueue<JobSubmission>> state_;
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

    /** @brief 单次任务调用时的视图与上下文（视图生命周期由调度器/Job 保证到本次执行结束）。 */
    struct TaskCall
    {
        std::span<const memory::ConstByteSpan> inputs; ///< 按端口下标排列的只读输入视图。
        std::span<memory::ByteSpan> outputs; ///< 按端口下标排列的可写输出视图。
        memory::ByteSpan workspace; ///< 私有 workspace 可写视图；无 workspace 时为空。
        JobKey key{};               ///< 数据流 join key。
        JobId id{};                 ///< 本次 Job 执行实例 id。
        void* execution_context = nullptr; ///< Lane 提供的后端私有执行上下文（CPU 为 nullptr）。
    };

    /** @brief 任务函数签名：模块 context 归 TaskDescriptor 所有，execution_context 来自 Lane。 */
    using TaskFn = TaskResult (*)(const TaskCall& call, void* context);

    /** @brief 任务执行描述符；由模板/计划在注册期创建并长期只读持有。 */
    struct TaskDescriptor
    {
        TaskFn fn = nullptr;     ///< 执行函数。
        void* context = nullptr; ///< 模块/模板上下文（引擎、配置等），长期有效。
        ExecutionMode mode = ExecutionMode::Sync; ///< 执行模式，需与目标 Lane 支持的模式匹配。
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
     * @brief 提交给 Lane 的一次执行工作单元：一个节点实例在某个 key 上的一次调用。
     *
     * 纯值类型（可默认构造、可移动赋值），由调度器/上层组装后 move 给 Lane；
     * 不驻留任何 allocator 状态，可在固定环形缓冲中传递。inputs/outputs/workspace
     * 是非拥有视图，其内存由调度器持有的 Job/Slot 引用保持到 Completion 被处理；
     * Lane 在 Completion fire 后不得继续访问这些视图。
     */
    struct WorkItem
    {
        const TaskDescriptor* task =
            nullptr; ///< 执行描述符；归模板/计划所有，生命周期长于 WorkItem。
        std::span<const memory::ConstByteSpan> inputs; ///< 按端口下标排列的只读输入视图。
        std::span<memory::ByteSpan> outputs; ///< 按端口下标排列的可写输出视图。
        memory::ByteSpan workspace;          ///< 私有 workspace 可写视图；可空。
        JobKey key{};                        ///< 数据流 join key。
        JobId id{};                          ///< 本次执行实例 id。
        std::uint32_t node_id = 0;           ///< 节点编号（用于统计/trace 关联）。
        Completion* completion = nullptr; ///< 完成信号；由调度器持有，Lane 仅借用。
        /**
         * @brief 上游完成依赖 token（如 GPU 跨 stream 等待）。
         *
         * 调度器从图边推导并填充；Lane 必须在执行/提交前兑现这些依赖。
         * CPU Lane 要求每个依赖已经 fired()，否则拒绝提交；CUDA Lane 未来可将其
         * 翻译为设备端 event 等待。依赖数组只需在 try_submit 返回前有效。
         */
        std::span<const Completion* const> dependencies{};
        void* execution_context = nullptr; ///< Lane 执行时填入 TaskCall 的后端私有上下文。
    };

    /**
     * @brief 执行后端抽象接口：提交 WorkItem、管理执行并发容量并上报真实完成。
     *
     * Lane 拥有执行上下文（线程池、CUDA stream 池等），不拥有 Job/Slot；所有成功接受的
     * WorkItem 必须最终通过其 Completion（fire + CompletionSink::notify）恰好上报一次。
     * 调度器只依赖本接口与 LaneCapability/容量声明，不感知底层线程或 stream 实现。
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
        /** @brief 返回真正可同时执行的 WorkItem 数量（CPU worker 数 / CUDA stream 数）。 */
        virtual std::size_t execution_concurrency() const noexcept = 0;
        /**
         * @brief 返回允许的已接受未完成 WorkItem 上限。
         * @return 默认等于 execution_concurrency()；后端可放宽以支持内部排队深度。
         */
        virtual std::size_t admission_capacity() const noexcept { return execution_concurrency(); }
        /** @brief 是否支持指定的任务执行模式。 */
        virtual bool supports_mode(ExecutionMode mode) const noexcept = 0;
        /**
         * @brief 尝试接受一个 WorkItem，非阻塞。
         * @param work 待执行工作；被接受时 move 进 Lane，库存/容量满或模式不匹配返回 false。
         * @return 成功接受返回 true；失败返回 false 且不得 fire 其 Completion。
         */
        virtual bool try_submit(WorkItem&& work) noexcept = 0;
        /** @brief 关闭提交入口；已接受的 WorkItem 仍需完成并上报。 */
        virtual void close() noexcept = 0;
        /** @brief 等待所有已接受的 WorkItem 完成（Completion 已 fire 并通知 sink）。 */
        virtual void drain() = 0;
    };

} // namespace fluxel::execution
