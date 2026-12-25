#pragma once

#include <memory/memory.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>

namespace fluxel::runtime {

    /** @brief 槽位身份：index 标识池内槽位，generation 防止旧句柄误操作新槽位。 */
    struct SlotId
    {
        std::size_t index = 0;        ///< 槽位在 SlotPool 内的固定下标。
        std::uint64_t generation = 0; ///< 槽位代际；从 1 开始，0 表示空句柄。

        /** @brief 比较两个槽位身份的 index 与 generation。 */
        bool operator==(const SlotId&) const noexcept = default;
    };

    /** @brief SlotPool 的线程安全统计快照。 */
    struct SlotPoolStats
    {
        std::size_t capacity = 0;           ///< 池容量（同时在途槽位上限）。
        std::size_t in_use = 0;             ///< 当前已获取但尚未归还的槽位数。
        std::size_t peak_in_use = 0;        ///< 历史峰值 in_use。
        std::uint64_t total_acquires = 0;   ///< 累计成功 acquire 次数。
        std::uint64_t total_releases = 0;   ///< 累计成功 release 次数。
        std::uint64_t acquire_failures = 0; ///< 名额耗尽或等待超时的失败次数。
    };

    namespace detail {
        struct SlotPoolState;
    } // namespace detail

    class SlotPool;

    /**
     * @brief 槽位句柄，move-only RAII。
     *
     * 持有一个槽位身份与其非拥有 workspace 视图；析构或显式 release() 时通过
     * 创建它的 SlotPool 归还槽位使用权，供后续任务复用。底层 slab 内存由
     * SlotPool 统一持有，Slot 不负责释放内存。
     *
     * 重要约束：调用方必须确保只在所有 CPU/GPU 使用者真正完成后，
     * 才让本对象析构或调用 release()。异步路径应把 Slot 移动到
     * Completion/完成事件，由完成事件触发归还，不得在入队后立即释放。
     */
    class Slot
    {
    public:
        /** @brief 构造空句柄；valid() 为 false。 */
        Slot() noexcept;
        /** @brief 若持有有效槽位则归还给 SlotPool。 */
        ~Slot();

        /** @brief 移动构造：转移槽位所有权，源句柄变为无效。 */
        Slot(Slot&& other) noexcept;
        /** @brief 移动赋值：先归还当前槽位，再接管源句柄；支持自赋值。 */
        Slot& operator=(Slot&& other) noexcept;
        /** @brief 禁止拷贝：槽位句柄独占槽位使用权。 */
        Slot(const Slot&) = delete;
        Slot& operator=(const Slot&) = delete;

        /** @brief 是否持有一个有效槽位；空布局槽位仍为 true，但数据视图为空。 */
        bool valid() const noexcept;
        /** @brief 返回槽位身份；空句柄返回 {0, 0}。 */
        SlotId id() const noexcept;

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

        /** @brief 归还槽位使用权并清空句柄；幂等，空句柄为空操作。 */
        void release() noexcept;

    private:
        friend class SlotPool;
        /** @brief 由 SlotPool 在持锁状态下构造有效槽位句柄，调用方保证 pool 指针有效。 */
        Slot(SlotPool* pool, SlotId id, memory::ByteSpan workspace, std::size_t alignment) noexcept;

        SlotPool* pool_ = nullptr;
        SlotId id_{};
        memory::ByteSpan workspace_{};
        std::size_t alignment_ = 0;
    };

    /**
     * @brief 同形状固定容量槽位池：统一申请槽位内存并管理槽位准入与 generation。
     *
     * 构造时一次性向 MemoryPool 预留全部槽位所需的连续 workspace（slab），
     * 并为每个槽位划分稳定、对齐的地址；acquire/release 热路径不再分配或释放内存。
     * 每个 Slot 绑定一个稳定 workspace 与槽位身份，SlotPool 生命周期内地址不变。
     * 空 SlotLayout 不向 MemoryPool 申请内存，但仍按容量管理槽位占用。
     * try_acquire/try_acquire_for/Slot::release/stats 均线程安全，等待者通过条件变量唤醒。
     * 丢新/丢旧/阻塞等策略属于上层 JobQueue，不在本类内实现。
     *
     * 约束：SlotPool 生命周期必须长于其创建的所有 Slot，且 MemoryPool 生命周期
     * 必须长于 SlotPool；析构 SlotPool 时仍持有的 Slot 不能再被使用或释放。
     */
    class SlotPool
    {
    public:
        /**
         * @brief 构造槽位池并一次性预留全部槽位内存。
         * @param pool 底层内存池，生命周期必须长于本池。
         * @param layout 单个槽位的固定 workspace 布局；空布局不分配 slab。
         * @param capacity 同时在途槽位上限，必须 > 0。
         * @throws common::Error capacity == 0、布局大小溢出、内存池不支持某个 location，
         *         或底层分配失败；构造失败不会留下部分预留。
         */
        SlotPool(memory::MemoryPool& pool, memory::SlotLayout layout, std::size_t capacity);
        /** @brief 释放 slab 并销毁槽位池；要求所有 Slot 已先销毁。 */
        ~SlotPool();

        /** @brief 禁止拷贝：槽位池持有独立 slab 与同步状态。 */
        SlotPool(const SlotPool&) = delete;
        SlotPool& operator=(const SlotPool&) = delete;
        /** @brief 禁止移动：已有 Slot 持有指向本对象的非拥有指针。 */
        SlotPool(SlotPool&&) = delete;
        SlotPool& operator=(SlotPool&&) = delete;

        /**
         * @brief 非阻塞尝试获取一个槽位。
         * @return 成功返回有效 Slot；名额耗尽返回空句柄并累加 acquire_failures。
         */
        Slot try_acquire();
        /**
         * @brief 在 timeout 内等待空余名额后获取一个槽位。
         * @param timeout 最大等待时长；<= 0 时等效于立即尝试。
         * @return 成功返回有效 Slot；超时返回空句柄并累加 acquire_failures。
         */
        Slot try_acquire_for(std::chrono::steady_clock::duration timeout);

        /** @brief 返回线程安全的统计快照。 */
        SlotPoolStats stats() const noexcept;
        /** @brief 返回池容量。 */
        std::size_t capacity() const noexcept;
        /** @brief 返回绑定的槽位布局。 */
        const memory::SlotLayout& layout() const noexcept;
        /** @brief 返回绑定的内存池。 */
        memory::MemoryPool& pool() const noexcept;

    private:
        friend class Slot;
        /** @brief 校验身份后归还槽位并推进 generation；供 Slot::release() 调用。 */
        void release_slot(SlotId id) noexcept;
        // 调用方必须已持有 state_->mutex；返回时保持锁内状态一致。
        Slot try_acquire_locked();

        std::unique_ptr<detail::SlotPoolState> state_;
    };

} // namespace fluxel::runtime
