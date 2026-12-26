#pragma once

#include <memory/memory.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace fluxel::runtime {

    /** @brief 槽位身份：index 标识 SlotClass 内的固定槽位，generation 防止旧句柄误操作新槽位。 */
    struct SlotId
    {
        std::size_t index = 0;        ///< 槽位在所属 SlotClass 内的固定下标。
        std::uint64_t generation = 0; ///< 槽位代际；从 1 开始，0 表示空句柄。

        /** @brief 比较两个槽位身份的 index 与 generation。 */
        bool operator==(const SlotId&) const noexcept = default;
    };

    /** @brief SlotClass 身份：在所属 SlotPool 内唯一；默认构造为无效值。 */
    struct SlotClassId
    {
        static constexpr std::size_t invalid_value = static_cast<std::size_t>(-1);

        std::size_t value = invalid_value; ///< SlotPool 内向 classes 注册的顺序下标。

        /** @brief 是否为有效 class id。 */
        bool valid() const noexcept { return value != invalid_value; }

        /** @brief 比较两个 SlotClassId 的 value。 */
        bool operator==(const SlotClassId&) const noexcept = default;
    };

    /** @brief 注册一个 SlotClass 的配置：固定 layout 与槽位容量。 */
    struct SlotClassSpec
    {
        memory::SlotLayout layout; ///< 该 class 内每个槽位共享的 workspace 布局。
        std::size_t capacity = 0;  ///< 该 class 的槽位数量，必须 > 0。
    };

    /** @brief SlotPool 的线程安全统计快照（聚合所有 SlotClass）。 */
    struct SlotPoolStats
    {
        std::size_t class_count = 0; ///< 已注册的 SlotClass 数量。
        std::size_t capacity = 0;    ///< 所有 class 的槽位容量总和。
        std::size_t in_use = 0; ///< 所有 class 当前已获取但尚未归还的槽位总数。
        std::size_t peak_in_use = 0;        ///< 聚合 in_use 的历史峰值。
        std::uint64_t total_acquires = 0;   ///< 累计成功 acquire 次数。
        std::uint64_t total_releases = 0;   ///< 累计成功 release 次数。
        std::uint64_t acquire_failures = 0; ///< 名额耗尽或等待超时的失败次数。
    };

    namespace detail {
        struct SlotRecord;
        struct SlotPoolState;
        struct JobQueueState;
    } // namespace detail

    class SlotPool;

    /**
     * @brief 槽位共享引用句柄。
     *
     * Slot 可拷贝，多个句柄共享同一槽位使用权与 payload；拷贝只增加内部引用计数，
     * 不复制数据也不申请新槽位。只有最后一个句柄析构或 release() 时，槽位才归还给
     * 创建它的 SlotPool 供后续复用。底层 slab 由 SlotPool 持有，Slot 不负责释放内存。
     *
     * 句柄携带槽位身份（SlotId）、所属 SlotClass/Layout 与 workspace 视图；多个句柄
     * 可以并发读取同一槽位，但 payload 的写入与读取同步由上层 Job/Completion 约束，
     * Slot 自身不提供数据锁。不同 Slot 句柄对象的并发拷贝/释放是安全的；同一个 Slot
     * 对象本身仍应避免无同步的并发读写。
     *
     * 重要约束：调用方必须确保只在所有 CPU/GPU 使用者真正完成后，才让最后一个引用
     * 析构或 release()。异步路径应把 Slot 移动到 Completion/完成事件，由完成事件触发
     * 最终释放，不得在入队后立即释放。SlotPool 生命周期必须长于所有 Slot。
     */
    class Slot
    {
    public:
        /** @brief 构造空句柄；valid() 为 false。 */
        Slot() noexcept;
        /** @brief 释放当前持有的引用；若是最后一个引用则归还槽位。 */
        ~Slot();

        /** @brief 拷贝句柄：共享同一槽位并增加引用计数。 */
        Slot(const Slot& other) noexcept;
        /** @brief 拷贝赋值：先释放当前引用，再共享 other 的槽位。 */
        Slot& operator=(const Slot& other) noexcept;
        /** @brief 移动构造：转移当前引用，不改变槽位引用计数。 */
        Slot(Slot&& other) noexcept;
        /** @brief 移动赋值：先释放当前引用，再接管 other 的引用。 */
        Slot& operator=(Slot&& other) noexcept;

        /** @brief 是否持有一个有效槽位引用；空布局槽位仍为 true，但数据视图为空。 */
        bool valid() const noexcept;
        /** @brief 返回槽位身份；空句柄返回 {0, 0}。 */
        SlotId id() const noexcept;
        /** @brief 返回所属 SlotClass 身份；空句柄返回 SlotClassId{}（无效值）。 */
        SlotClassId class_id() const noexcept;
        /**
         * @brief 返回所属 SlotClass 的固定布局。
         * @return 该槽位所属 SlotClass 的 SlotLayout 引用。
         * @throws common::Error 当前句柄为空。
         */
        const memory::SlotLayout& layout() const;

        /** @brief 返回槽位 workspace 首地址；空句柄或空布局返回空指针。 */
        void* data() noexcept;
        /** @brief 返回槽位 workspace 只读首地址；空句柄或空布局返回空指针。 */
        const void* data() const noexcept;
        /** @brief 返回槽位 workspace 可写字节视图；空句柄或空布局返回空视图。 */
        memory::ByteSpan bytes() noexcept;
        /** @brief 返回槽位 workspace 只读字节视图；空句柄或空布局返回空视图。 */
        memory::ConstByteSpan bytes() const noexcept;
        /**
         * @brief 返回槽位 workspace 字节数。
         * @return 有效非空布局返回 layout.required_bytes()；空句柄或空布局返回 0。
         */
        std::size_t size() const noexcept;
        /**
         * @brief 返回槽位 workspace 的对齐要求。
         * @return 有效非空布局返回 layout.max_alignment()；空句柄或空布局返回 0。
         */
        std::size_t alignment() const noexcept;

        /** @brief 释放当前句柄持有的引用；幂等，空句柄为空操作。 */
        void release() noexcept;

    private:
        friend class SlotPool;
        /** @brief 由 SlotPool 构造持有单个槽位引用的句柄。 */
        Slot(SlotPool* pool, detail::SlotRecord* record) noexcept;

        SlotPool* pool_ = nullptr;
        detail::SlotRecord* record_ = nullptr;
    };

    /**
     * @brief 多 SlotClass 槽位池：按 layout 分桶管理槽位准入，并共享同一个 MemoryPool 分配器。
     *
     * 每个 SlotClass 表示一种同形状分配桶：固定 SlotLayout、固定 capacity、独立 slab
     * （或空布局不申请内存）、独立 SlotRecord 数组/空闲栈/generation 与等待条件变量。
     * SlotClass 只表示槽位形状，不代表 Job/Task 类型；相同 layout 在同一个 SlotPool 内
     * 只允许注册一次。
     *
     * 所有 SlotClass 共享构造时传入的同一个 MemoryPool 分配器实例，但每个非空 class
     * 通过 MemoryPool::reserve() 各自持有独立的 MemoryReservation slab；共享 MemoryPool
     * 表示共享分配器/缓存/统计，不要求不同 layout 的 slab 物理连续。空布局 class 不申请内存。
     * 每个 class 的 workspace 在构造期划分完成，acquire/release 热路径不分配或释放内存。
     * try_acquire/try_acquire_for/Slot::release/stats 均线程安全，等待者通过 class 条件变量唤醒。
     * 丢新/丢旧/阻塞等策略属于上层 JobQueue，不在本类内实现。
     *
     * 约束：SlotPool 生命周期必须长于其创建的所有 Slot，且 MemoryPool 生命周期
     * 必须长于 SlotPool；析构 SlotPool 时仍持有的 Slot 不能再被使用或释放。
     */
    class SlotPool
    {
    public:
        /**
         * @brief 构造槽位池并一次性注册所有 SlotClass、预留各自 slab。
         * @param pool 底层内存池分配器，生命周期必须长于本池。
         * @param classes SlotClass 配置列表，不能为空；每个容量必须 > 0 且 layout 不可重复。
         * @throws common::Error classes 为空、容量为 0、layout 重复、容量/布局大小溢出、
         *         内存池不支持某个 location，或底层分配失败；构造失败不会留下部分 class/slab。
         */
        SlotPool(memory::MemoryPool& pool, std::vector<SlotClassSpec> classes);
        /** @brief 释放所有 class 的 slab 并销毁槽位池；要求所有 Slot 已先销毁。 */
        ~SlotPool();

        /** @brief 禁止拷贝：槽位池持有独立 slab 与同步状态。 */
        SlotPool(const SlotPool&) = delete;
        SlotPool& operator=(const SlotPool&) = delete;
        /** @brief 禁止移动：已有 Slot 持有指向本对象的非拥有指针。 */
        SlotPool(SlotPool&&) = delete;
        SlotPool& operator=(SlotPool&&) = delete;

        /**
         * @brief 在指定 SlotClass 中非阻塞尝试获取一个槽位。
         * @param class_id 目标 SlotClass 身份。
         * @return 成功返回有效 Slot；该 class 名额耗尽返回空句柄并累加 acquire_failures。
         * @throws common::Error class_id 无效。
         */
        Slot try_acquire(SlotClassId class_id);
        /**
         * @brief 在指定 SlotClass 中等待空余名额并获取一个槽位。
         * @param class_id 目标 SlotClass 身份。
         * @param timeout 最大等待时长；<= 0 时等效于立即尝试。
         * @return 成功返回有效 Slot；超时返回空句柄并累加 acquire_failures。
         * @throws common::Error class_id 无效。
         */
        Slot try_acquire_for(SlotClassId class_id, std::chrono::steady_clock::duration timeout);

        /** @brief 返回所有 SlotClass 聚合的线程安全统计快照。 */
        SlotPoolStats stats() const noexcept;
        /** @brief 返回已注册的 SlotClass 数量。 */
        std::size_t class_count() const noexcept;
        /**
         * @brief 按布局内容查找已注册的 SlotClass。
         * @param layout 待查找的布局。
         * @return 找到返回对应 class id，否则返回 std::nullopt。
         */
        std::optional<SlotClassId> find_class(const memory::SlotLayout& layout) const noexcept;
        /**
         * @brief 返回指定 SlotClass 的布局。
         * @param class_id SlotClass 身份。
         * @return 对应布局引用。
         * @throws common::Error class_id 无效。
         */
        const memory::SlotLayout& layout(SlotClassId class_id) const;
        /**
         * @brief 返回指定 SlotClass 的容量。
         * @param class_id SlotClass 身份。
         * @return class 的槽位容量。
         * @throws common::Error class_id 无效。
         */
        std::size_t capacity(SlotClassId class_id) const;
        /** @brief 返回共享的底层内存池。 */
        memory::MemoryPool& pool() const noexcept;

    private:
        friend class Slot;
        /** @brief 最后一个 Slot 引用释放后校验 class/index/generation 并归还槽位。 */
        void release_slot(SlotClassId class_id, SlotId id) noexcept;
        // 调用方必须已持有 state_->mutex 且已校验 class_id；返回时保持锁内状态一致。
        Slot try_acquire_locked(SlotClassId class_id);

        std::unique_ptr<detail::SlotPoolState> state_;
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

    /** @brief 提交队列满时的溢出策略。 */
    enum class DropPolicy : std::uint8_t
    {
        Block,      ///< 阻塞提交线程，直到有空位或队列关闭。
        DropNewest, ///< 拒绝新到的提交条目。
        DropOldest  ///< 淘汰最旧的已入队条目，接受新条目。
    };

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
     * @brief 有界提交队列：多生产者单消费者的准进入/过载策略层。
     *
     * 线程安全：允许多个生产线程并发 push，内部互斥量保护环形缓冲/计数/统计；
     * 消费端通常由单一调度器线程 try_pop（调度器不阻塞），也提供独立消费者用的
     * pop_for。队列元素 JobSubmission 按值存放在构造期预分配的固定环形缓冲中，
     * 稳态不产生堆分配。队列不解释 Job 状态、不访问 SlotPool/JobPool；被拒绝或
     * 被淘汰的 Submission 由调用方处理（析构即释放其 Slot 引用）。
     *
     * 策略行为：Block 在 push/push_for 时阻塞提交线程，try_push 与 try_pop 不阻塞；
     * DropNewest 拒绝新条目；DropOldest 淘汰最旧条目并通过 PushOutcome 返回。
     * 被接受或淘汰时移走入参 submission；被拒绝时入参保持原样（所有权仍在调用方）。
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
        std::unique_ptr<detail::JobQueueState> state_;
    };

} // namespace fluxel::runtime
