// Fluxel runtime 模块内部 JobPool 原语；不通过 api/ 暴露，不属于公开接口。
#pragma once

#include <runtime/detail/job.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

namespace fluxel::runtime {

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

} // namespace fluxel::runtime
