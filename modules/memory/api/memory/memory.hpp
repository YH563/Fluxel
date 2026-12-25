#pragma once

#include <common/common.hpp>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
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
     * @throws common::Error 字节数不是 sizeof(T) 的整数倍，或首地址未按 T 对齐。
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

    /**
     * @brief 槽位所需的固定 workspace 布局。
     *
     * 构造时校验 buffer 描述，按各自 alignment 计算偏移，并把总大小对齐到最大 alignment。
     */
    class SlotLayout
    {
    public:
        /** @brief 空布局；required_bytes() 为 0。 */
        SlotLayout() = default;

        /**
         * @brief 根据 buffer 描述构造布局并校验其合法性。
         * @throws common::Error 名称空/重复、大小非正、对齐非法或布局大小溢出。
         */
        explicit SlotLayout(std::vector<BufferSpec> buffers);

        /** @brief 返回全部 buffer 描述。 */
        std::span<const BufferSpec> buffers() const noexcept { return buffers_; }
        /** @brief 返回 buffer 数量。 */
        std::size_t buffer_count() const noexcept { return buffers_.size(); }
        /** @brief 返回布局所需的总字节数（含对齐填充）。 */
        std::size_t required_bytes() const noexcept { return required_bytes_; }
        /** @brief 返回布局中所有 buffer 的最大对齐要求。 */
        std::size_t max_alignment() const noexcept { return max_alignment_; }

        /** @brief 按名称查找 buffer 下标；未找到返回 std::nullopt。 */
        std::optional<std::size_t> index_of(std::string_view name) const noexcept;
        /** @brief 按下标返回 buffer 的字节偏移。
         * @throws common::Error 下标越界。 */
        std::size_t offset_of(std::size_t index) const;
        /** @brief 按名称返回 buffer 的字节偏移。
         * @throws common::Error 名称不存在。 */
        std::size_t offset_of(std::string_view name) const;

        /** @brief 从可写整块 storage 中切出指定 buffer 的可写视图。
         * @throws common::Error 下标越界、storage 过小或未按布局对齐。 */
        ByteSpan view(ByteSpan storage, std::size_t index) const;
        /** @brief 从只读整块 storage 中切出指定 buffer 的只读视图。 */
        ConstByteSpan view(ConstByteSpan storage, std::size_t index) const;
        /** @brief 按名称切出可写 buffer 视图。 */
        ByteSpan view(ByteSpan storage, std::string_view name) const;
        /** @brief 按名称切出只读 buffer 视图。 */
        ConstByteSpan view(ConstByteSpan storage, std::string_view name) const;

    private:
        std::vector<BufferSpec> buffers_;
        std::vector<std::size_t> offsets_;
        std::size_t required_bytes_ = 0;
        std::size_t max_alignment_ = 1;
    };

    class MemoryPool;

    /**
     * @brief 内存预留句柄，move-only RAII 对象。
     *
     * 析构或 reset() 时把整块内存归还给创建它的 MemoryPool。
     * 约束：MemoryPool 生命周期必须长于所有由它创建的 MemoryReservation。
     */
    class MemoryReservation
    {
    public:
        MemoryReservation() noexcept = default;
        ~MemoryReservation();

        MemoryReservation(MemoryReservation&& other) noexcept;
        MemoryReservation& operator=(MemoryReservation&& other) noexcept;
        MemoryReservation(const MemoryReservation&) = delete;
        MemoryReservation& operator=(const MemoryReservation&) = delete;

        /** @brief 是否持有一块有效内存。 */
        bool valid() const noexcept { return data_ != nullptr; }
        /** @brief 返回预留内存的首地址。 */
        void* data() noexcept { return data_; }
        /** @brief 返回预留内存的只读首地址。 */
        const void* data() const noexcept { return data_; }
        /** @brief 返回预留字节数。 */
        std::size_t size() const noexcept { return size_; }
        /** @brief 返回分配时的对齐值。 */
        std::size_t alignment() const noexcept { return alignment_; }

        /** @brief 返回整块可写字节视图。 */
        ByteSpan bytes() noexcept { return {static_cast<std::byte*>(data_), size_}; }
        /** @brief 返回整块只读字节视图。 */
        ConstByteSpan bytes() const noexcept
        {
            return {static_cast<const std::byte*>(data_), size_};
        }

        /** @brief 归还内存并清空句柄；无有效预留时为空操作。 */
        void reset() noexcept;

    private:
        friend class MemoryPool;
        MemoryReservation(MemoryPool* pool, void* data, std::size_t size,
                          std::size_t alignment) noexcept;

        MemoryPool* pool_ = nullptr;
        void* data_ = nullptr;
        std::size_t size_ = 0;
        std::size_t alignment_ = 0;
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

    /**
     * @brief 内存池抽象：负责实际内存分配/回收与位置能力。
     *
     * SlotPool 不直接管理底层内存，而是通过 SlotMemoryProvider 使用本接口。
     */
    class MemoryPool
    {
    public:
        virtual ~MemoryPool() = default;
        MemoryPool(const MemoryPool&) = delete;
        MemoryPool& operator=(const MemoryPool&) = delete;

        /**
         * @brief 预留一块指定大小和对齐的内存。
         * @throws common::Error bytes==0、alignment 非 2 的幂或底层返回空指针。
         */
        MemoryReservation reserve(std::size_t bytes,
                                  std::size_t alignment = alignof(std::max_align_t));
        /** @brief 返回当前内存池统计快照。 */
        MemoryPoolStats stats() const noexcept;

        /** @brief 当前池是否支持指定内存位置；默认只支持 Host。 */
        virtual bool supports(MemoryLocation location) const noexcept
        {
            return location == MemoryLocation::Host;
        }

    protected:
        MemoryPool() = default;

        /** @brief 由派生类实现的实际分配；失败可抛异常或返回 nullptr。 */
        virtual void* allocate(std::size_t bytes, std::size_t alignment) = 0;
        /** @brief 由派生类实现的实际回收；不得抛异常。 */
        virtual void deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept = 0;

        /** @brief 记录一次后端新分配（供派生类统计使用）。 */
        void record_backend_allocation() noexcept;
        /** @brief 记录一次空闲块复用（供派生类统计使用）。 */
        void record_block_reuse() noexcept;

    private:
        friend class MemoryReservation;
        void release(void* ptr, std::size_t bytes, std::size_t alignment) noexcept;

        mutable std::mutex stats_mutex_;
        MemoryPoolStats stats_{};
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
        HostMemoryPool() = default;
        ~HostMemoryPool() override;

        HostMemoryPool(const HostMemoryPool&) = delete;
        HostMemoryPool& operator=(const HostMemoryPool&) = delete;

    protected:
        void* allocate(std::size_t bytes, std::size_t alignment) override;
        void deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept override;

    private:
        struct FreeBlock
        {
            void* ptr = nullptr;
            std::size_t bytes = 0;
            std::size_t alignment = 0;
        };

        std::mutex mutex_;
        std::vector<FreeBlock> free_blocks_;
    };

    /**
     * @brief 把 MemoryPool + SlotLayout 组合成槽位内存提供者。
     *
     * 构造时检查 pool 是否支持布局中的全部 location；reserve() 返回整块布局内存。
     */
    class SlotMemoryProvider
    {
    public:
        /**
         * @brief 绑定内存池和布局。
         * @throws common::Error 内存池不支持布局中的某个 memory location。
         */
        SlotMemoryProvider(MemoryPool& pool, SlotLayout layout);

        /** @brief 按布局预留整块内存；空布局返回空的 reservation。 */
        MemoryReservation reserve() const;

        /** @brief 返回绑定的布局。 */
        const SlotLayout& layout() const noexcept { return layout_; }
        /** @brief 返回绑定的内存池。 */
        MemoryPool& pool() const noexcept { return *pool_; }

    private:
        MemoryPool* pool_ = nullptr;
        SlotLayout layout_;
    };

} // namespace fluxel::memory
