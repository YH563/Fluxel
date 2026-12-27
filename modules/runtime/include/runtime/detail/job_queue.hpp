// Fluxel runtime 模块内部提交队列原语；不通过 api/ 暴露，不属于公开接口。
#pragma once

#include <common/common.hpp>
#include <runtime/detail/job.hpp>
#include <runtime/detail/slot.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>

namespace fluxel::runtime {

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

} // namespace fluxel::runtime
