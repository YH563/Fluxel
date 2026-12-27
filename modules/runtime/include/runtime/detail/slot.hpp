// Fluxel runtime 模块内部槽位原语；不通过 api/ 暴露，不属于公开接口。
#pragma once

#include <memory/memory.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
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

} // namespace fluxel::runtime
