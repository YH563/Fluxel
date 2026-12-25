#pragma once

#include <common/common.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace fluxel::memory {

    /** @brief 可写字节视图。 */
    using ByteSpan = std::span<std::byte>;
    /** @brief 只读字节视图。 */
    using ConstByteSpan = std::span<const std::byte>;

    /** @brief 带类型的可写视图；仅表示内存布局，不负责生命周期。 */
    template <typename T> using TypedSpan = std::span<T>;
    /** @brief 带类型的只读视图；仅表示内存布局，不负责生命周期。 */
    template <typename T> using ConstTypedSpan = std::span<const T>;

    /**
     * @brief 将可写字节视图转换为带类型/对齐校验的 TypedSpan<T>。
     * @param bytes 待转换的可写字节视图。
     * @return 与 bytes 共享底层存储的 TypedSpan<T>。
     * @throws common::Error 字节数不是 sizeof(T) 的整数倍，或首地址未按 T 对齐。
     *
     * 模板实现保留在公开头文件，以便调用方对任意 T 实例化。
     */
    template <typename T> TypedSpan<T> as_typed(ByteSpan bytes)
    {
        static_assert(!std::is_const_v<T>, "as_typed<T> requires a non-const T");
        if (bytes.size() % sizeof(T) != 0) {
            throw common::Error("as_typed: byte span size is not a multiple of sizeof(T)");
        }
        if (!bytes.empty() && reinterpret_cast<std::uintptr_t>(bytes.data()) % alignof(T) != 0) {
            throw common::Error("as_typed: byte span is not aligned for T");
        }
        return TypedSpan<T>(reinterpret_cast<T*>(bytes.data()), bytes.size() / sizeof(T));
    }

    /**
     * @brief 将只读字节视图转换为带类型/对齐校验的 ConstTypedSpan<T>。
     * @param bytes 待转换的只读字节视图。
     * @return 与 bytes 共享底层存储的 ConstTypedSpan<T>。
     * @throws common::Error 字节数不是 sizeof(T) 的整数倍，或首地址未按 T 对齐。
     */
    template <typename T> ConstTypedSpan<T> as_typed(ConstByteSpan bytes)
    {
        static_assert(!std::is_const_v<T>, "as_typed<T> requires a non-const T");
        if (bytes.size() % sizeof(T) != 0) {
            throw common::Error("as_typed: byte span size is not a multiple of sizeof(T)");
        }
        if (!bytes.empty() && reinterpret_cast<std::uintptr_t>(bytes.data()) % alignof(T) != 0) {
            throw common::Error("as_typed: byte span is not aligned for T");
        }
        return ConstTypedSpan<T>(reinterpret_cast<const T*>(bytes.data()),
                                 bytes.size() / sizeof(T));
    }

    /** @brief 槽位内存所在的存储位置；HostMemoryPool 当前只支持 Host。 */
    enum class MemoryLocation
    {
        Host,   ///< 普通 host 内存。
        Pinned, ///< 锁页 host 内存，供设备直接访问。
        Device  ///< 设备显存。
    };

    /** @brief 槽位中单个 buffer 的静态布局要求。 */
    struct BufferSpec
    {
        std::string name;                                  ///< buffer 名称，布局内唯一。
        std::size_t bytes = 0;                             ///< 字节大小，必须 > 0。
        std::size_t alignment = alignof(std::max_align_t); ///< 对齐要求，2 的幂。
        MemoryLocation location = MemoryLocation::Host;    ///< 期望的存储位置。
    };

    /** @brief MemoryPool 的线程安全统计快照。 */
    struct MemoryPoolStats
    {
        std::size_t active_reservations = 0;   ///< 当前未归还的 reservation 数量。
        std::size_t active_bytes = 0;          ///< 当前未归还的总字节数。
        std::size_t peak_active_bytes = 0;     ///< 历史峰值 active_bytes。
        std::uint64_t total_reservations = 0;  ///< 累计成功 reserve 次数。
        std::uint64_t backend_allocations = 0; ///< 真正向后端申请新块的次数。
        std::uint64_t reused_blocks = 0;       ///< 从空闲缓存复用的次数。
    };

    namespace detail {
        struct SlotLayoutState;
        struct MemoryReservationState;
        struct MemoryPoolState;
        struct HostMemoryPoolState;
    } // namespace detail

    /**
     * @brief 槽位所需的固定 workspace 布局。
     *
     * 构造时校验 buffer 描述，按各自 alignment 计算偏移，并把总大小对齐到最大 alignment。
     * 内部成员定义位于 include/memory/detail，公开头文件只保留接口声明。
     */
    class SlotLayout
    {
    public:
        /** @brief 空布局；required_bytes() 为 0。 */
        SlotLayout();
        /**
         * @brief 根据 buffer 描述构造布局并校验其合法性。
         * @throws common::Error 名称空/重复、大小非正、对齐非法或布局大小溢出。
         */
        explicit SlotLayout(std::vector<BufferSpec> buffers);
        /** @brief 释放布局内部状态。 */
        ~SlotLayout();

        /** @brief 拷贝布局（包含 buffer 描述与偏移计算信息）。 */
        SlotLayout(const SlotLayout& other);
        /** @brief 拷贝赋值布局。 */
        SlotLayout& operator=(const SlotLayout& other);
        /** @brief 移动布局；源对象变为有效空布局。 */
        SlotLayout(SlotLayout&& other) noexcept;
        /** @brief 移动赋值布局；覆盖前释放当前状态。 */
        SlotLayout& operator=(SlotLayout&& other) noexcept;

        /** @brief 返回全部 buffer 描述；空布局返回空 span。 */
        std::span<const BufferSpec> buffers() const noexcept;
        /** @brief 返回 buffer 数量。 */
        std::size_t buffer_count() const noexcept;
        /** @brief 返回布局所需的总字节数（含对齐填充）；空布局返回 0。 */
        std::size_t required_bytes() const noexcept;
        /** @brief 返回布局中所有 buffer 的最大对齐要求；空布局返回 1。 */
        std::size_t max_alignment() const noexcept;

        /**
         * @brief 按名称查找 buffer 下标。
         * @param name buffer 名称。
         * @return 找到时返回下标，否则返回 std::nullopt。
         */
        std::optional<std::size_t> index_of(std::string_view name) const noexcept;
        /**
         * @brief 按下标返回 buffer 的字节偏移。
         * @param index buffer 下标。
         * @return 相对整块布局起始地址的字节偏移。
         * @throws common::Error 下标越界。
         */
        std::size_t offset_of(std::size_t index) const;
        /**
         * @brief 按名称返回 buffer 的字节偏移。
         * @param name buffer 名称。
         * @return 相对整块布局起始地址的字节偏移。
         * @throws common::Error 名称不存在。
         */
        std::size_t offset_of(std::string_view name) const;

        /**
         * @brief 从可写整块 storage 中切出指定 buffer 的可写视图。
         * @param storage 至少 required_bytes() 且按 max_alignment() 对齐的整块存储。
         * @param index buffer 下标。
         * @return 指向该 buffer 起始地址、长度为 bytes 的可写视图。
         * @throws common::Error 下标越界、storage 过小或未按布局对齐。
         */
        ByteSpan view(ByteSpan storage, std::size_t index) const;
        /**
         * @brief 从只读整块 storage 中切出指定 buffer 的只读视图。
         * @param storage 至少 required_bytes() 且按 max_alignment() 对齐的整块存储。
         * @param index buffer 下标。
         * @return 指向该 buffer 起始地址、长度为 bytes 的只读视图。
         * @throws common::Error 下标越界、storage 过小或未按布局对齐。
         */
        ConstByteSpan view(ConstByteSpan storage, std::size_t index) const;
        /**
         * @brief 按名称切出可写 buffer 视图。
         * @param storage 至少 required_bytes() 且按 max_alignment() 对齐的整块存储。
         * @param name buffer 名称。
         * @return 对应的可写 buffer 视图。
         * @throws common::Error 名称不存在、storage 过小或未按布局对齐。
         */
        ByteSpan view(ByteSpan storage, std::string_view name) const;
        /**
         * @brief 按名称切出只读 buffer 视图。
         * @param storage 至少 required_bytes() 且按 max_alignment() 对齐的整块存储。
         * @param name buffer 名称。
         * @return 对应的只读 buffer 视图。
         * @throws common::Error 名称不存在、storage 过小或未按布局对齐。
         */
        ConstByteSpan view(ConstByteSpan storage, std::string_view name) const;

    private:
        std::unique_ptr<detail::SlotLayoutState> state_;
    };

    class MemoryPool;

    /**
     * @brief 内存预留句柄，move-only RAII 对象。
     *
     * 析构或 reset() 时把整块内存归还给创建它的 MemoryPool。
     * 空句柄的 valid() 为 false，data() 为 nullptr，size()/alignment() 为 0，
     * bytes() 为空视图。约束：MemoryPool 生命周期必须长于所有由它创建的
     * MemoryReservation。
     */
    class MemoryReservation
    {
    public:
        /** @brief 构造空句柄。 */
        MemoryReservation() noexcept;
        /** @brief 归还持有的内存；空句柄为空操作。 */
        ~MemoryReservation();

        /** @brief 移动构造：转移内存所有权，源句柄变为空。 */
        MemoryReservation(MemoryReservation&& other) noexcept;
        /** @brief 移动赋值：先归还当前内存，再接管源句柄。 */
        MemoryReservation& operator=(MemoryReservation&& other) noexcept;
        /** @brief 禁止拷贝：预留句柄独占内存所有权。 */
        MemoryReservation(const MemoryReservation&) = delete;
        MemoryReservation& operator=(const MemoryReservation&) = delete;

        /** @brief 是否持有一块有效内存。 */
        bool valid() const noexcept;
        /** @brief 返回预留内存的首地址；空句柄返回 nullptr。 */
        void* data() noexcept;
        /** @brief 返回预留内存的只读首地址；空句柄返回 nullptr。 */
        const void* data() const noexcept;
        /** @brief 返回预留字节数；空句柄返回 0。 */
        std::size_t size() const noexcept;
        /** @brief 返回分配时的对齐值；空句柄返回 0。 */
        std::size_t alignment() const noexcept;

        /** @brief 返回整块可写字节视图；空句柄返回空视图。 */
        ByteSpan bytes() noexcept;
        /** @brief 返回整块只读字节视图；空句柄返回空视图。 */
        ConstByteSpan bytes() const noexcept;

        /** @brief 归还内存并清空句柄；无有效预留时为空操作。 */
        void reset() noexcept;

    private:
        friend class MemoryPool;
        explicit MemoryReservation(std::unique_ptr<detail::MemoryReservationState> state) noexcept;
        std::unique_ptr<detail::MemoryReservationState> state_;
    };

    /**
     * @brief 内存池抽象：负责实际内存分配/回收与位置能力。
     *
     * SlotPool 通过本接口一次性预留槽位 slab，并在析构时归还。
     */
    class MemoryPool
    {
    public:
        /** @brief 释放内存池；调用方须保证没有存活的 MemoryReservation。 */
        virtual ~MemoryPool();
        /** @brief 禁止拷贝：内存池持有独立的分配器与统计状态。 */
        MemoryPool(const MemoryPool&) = delete;
        MemoryPool& operator=(const MemoryPool&) = delete;

        /**
         * @brief 预留一块指定大小和对齐的内存。
         * @param bytes 需要的字节数，必须 > 0。
         * @param alignment 对齐要求，必须为 2 的幂；默认按 max_align_t 对齐。
         * @return 持有新内存的 MemoryReservation；成功预留才更新统计。
         * @throws common::Error bytes==0、alignment 非 2 的幂、底层抛出异常或返回空指针。
         */
        MemoryReservation reserve(std::size_t bytes,
                                  std::size_t alignment = alignof(std::max_align_t));
        /** @brief 返回当前内存池统计快照。 */
        MemoryPoolStats stats() const noexcept;

        /**
         * @brief 当前池是否支持指定内存位置。
         * @param location 待检查的存储位置。
         * @return 支持返回 true；默认只支持 Host。
         */
        virtual bool supports(MemoryLocation location) const noexcept;

    protected:
        /** @brief 构造空内存池。 */
        MemoryPool();

        /**
         * @brief 由派生类实现的实际分配。
         * @param bytes 请求字节数。
         * @param alignment 请求对齐值。
         * @return 成功返回对齐内存首地址；失败可抛异常或返回 nullptr。
         */
        virtual void* allocate(std::size_t bytes, std::size_t alignment) = 0;
        /**
         * @brief 由派生类实现的实际回收；不得抛异常。
         * @param ptr allocate 返回的地址。
         * @param bytes 分配时的字节数。
         * @param alignment 分配时的对齐值。
         */
        virtual void deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept = 0;

        /** @brief 记录一次后端新分配（供派生类统计使用）。 */
        void record_backend_allocation() noexcept;
        /** @brief 记录一次空闲块复用（供派生类统计使用）。 */
        void record_block_reuse() noexcept;

    private:
        friend class MemoryReservation;
        void release(void* ptr, std::size_t bytes, std::size_t alignment) noexcept;

        std::unique_ptr<detail::MemoryPoolState> state_;
    };

    /**
     * @brief 默认 host 内存池。
     *
     * 使用对齐 operator new/delete，并按 (bytes, alignment) 缓存复用已归还块。
     * 析构时释放已缓存块；未归还的 MemoryReservation 必须先于池销毁（与 std::pmr 约定一致）。
     */
    class HostMemoryPool final : public MemoryPool
    {
    public:
        /** @brief 创建空的 host 内存池。 */
        HostMemoryPool();
        /** @brief 释放所有缓存块；调用方须保证没有存活的 MemoryReservation。 */
        ~HostMemoryPool() override;

        /** @brief 禁止拷贝：host 内存池独占空闲块缓存。 */
        HostMemoryPool(const HostMemoryPool&) = delete;
        HostMemoryPool& operator=(const HostMemoryPool&) = delete;

    protected:
        /** @brief 优先复用同 (bytes, alignment) 缓存块，否则调用对齐 operator new。 */
        void* allocate(std::size_t bytes, std::size_t alignment) override;
        /** @brief 将块放回空闲缓存，实际释放推迟到复用或池析构。 */
        void deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept override;

    private:
        std::unique_ptr<detail::HostMemoryPoolState> state_;
    };

} // namespace fluxel::memory
