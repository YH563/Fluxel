// Fluxel runtime 模块内部 Job 原语；不通过 api/ 暴露，不属于公开接口。
#pragma once

#include <runtime/detail/slot.hpp>

#include <chrono>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

namespace fluxel::runtime {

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

} // namespace fluxel::runtime
