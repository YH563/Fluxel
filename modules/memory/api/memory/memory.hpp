#pragma once

#include "common/common.hpp"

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

    /** @brief 可写字节视图。 Writable byte view. */
    using ByteSpan = std::span<std::byte>;
    /** @brief 只读字节视图。 Read-only byte view. */
    using ConstByteSpan = std::span<const std::byte>;

    /**
     * @brief 带类型的可写视图；仅表示内存布局，不负责生命周期。
     *        Typed writable view; represents memory layout only and does not manage lifetime.
     */
    template <typename T> using TypedSpan = std::span<T>;
    /**
     * @brief 带类型的只读视图；仅表示内存布局，不负责生命周期。
     *        Typed read-only view; represents memory layout only and does not manage lifetime.
     */
    template <typename T> using ConstTypedSpan = std::span<const T>;

    /**
     * @brief 将可写字节视图转换为带类型/对齐校验的 TypedSpan<T>。
     *        Convert a writable byte view into a type/alignment-checked TypedSpan<T>.
     * @param bytes 待转换的可写字节视图。
     *              Writable byte view to convert.
     * @return 与 bytes 共享底层存储的 TypedSpan<T>。
     *         TypedSpan<T> sharing the underlying storage with bytes.
     * @throws common::Error 字节数不是 sizeof(T) 的整数倍，或首地址未按 T 对齐。
     *                       Byte count is not a multiple of sizeof(T), or the base address is not
     *                       aligned for T.
     *
     * 模板实现保留在公开头文件，以便调用方对任意 T 实例化。
     * The template implementation stays in the public header so callers can instantiate it for
     * any T.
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
     *        Convert a read-only byte view into a type/alignment-checked ConstTypedSpan<T>.
     * @param bytes 待转换的只读字节视图。
     *              Read-only byte view to convert.
     * @return 与 bytes 共享底层存储的 ConstTypedSpan<T>。
     *         ConstTypedSpan<T> sharing the underlying storage with bytes.
     * @throws common::Error 字节数不是 sizeof(T) 的整数倍，或首地址未按 T 对齐。
     *                       Byte count is not a multiple of sizeof(T), or the base address is not
     *                       aligned for T.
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

    /**
     * @brief 槽位内存所在的存储位置；HostMemoryPool 当前只支持 Host。
     *        Storage location of slot memory; HostMemoryPool currently supports Host only.
     */
    enum class MemoryLocation
    {
        Host, ///< 普通 host 内存。 Ordinary host memory.
        Pinned, ///< 锁页 host 内存，供设备直接访问。 Pinned host memory for direct device access.
        Device ///< 设备显存。 Device memory.
    };

    /**
     * @brief 槽位中单个 buffer 的静态布局要求。
     *        Static layout requirement for a single buffer in a slot.
     */
    struct BufferSpec
    {
        std::string name;      ///< buffer 名称，布局内唯一。 Buffer
                               ///< name, unique within the layout.
        std::size_t bytes = 0; ///< 字节大小，必须 > 0。 Size in bytes;
                               ///< must be > 0.
        std::size_t alignment = alignof(std::max_align_t); ///< 对齐要求，2 的幂。 Alignment
                                                           ///< requirement, a power of two.
        MemoryLocation location = MemoryLocation::Host; ///< 期望的存储位置。 Expected storage
                                                        ///< location.
    };

    /**
     * @brief MemoryPool 的线程安全统计快照。
     *        Thread-safe statistics snapshot of a MemoryPool.
     */
    struct MemoryPoolStats
    {
        std::size_t active_reservations = 0; ///< 当前未归还的 reservation 数量。 Outstanding
                                             ///< reservations.
        std::size_t active_bytes = 0;      ///< 当前未归还的总字节数。 Outstanding bytes.
        std::size_t peak_active_bytes = 0; ///< 历史峰值 active_bytes。 Peak active_bytes.
        std::uint64_t total_reservations = 0; ///< 累计成功 reserve 次数。 Cumulative successful
                                              ///< reserves.
        std::uint64_t backend_allocations = 0; ///< 真正向后端申请新块的次数。 Actual backend
                                               ///< allocations of new blocks.
        std::uint64_t reused_blocks = 0; ///< 从空闲缓存复用的次数。 Reuses from the free
                                         ///< cache.
    };

    namespace detail {
        struct SlotLayoutState;
        struct MemoryReservationState;
        struct MemoryPoolState;
        struct HostMemoryPoolState;
    } // namespace detail

    /**
     * @brief 槽位所需的固定 storage 布局。
     *        Fixed storage layout required by a slot.
     *
     * 构造时校验 buffer 描述，按各自 alignment 计算偏移，并把总大小对齐到最大 alignment。
     * 内部成员定义位于 include/memory/detail，公开头文件只保留接口声明。
     * Validates buffer specs at construction, computes offsets per each buffer's alignment, and
     * aligns the total size to the maximum alignment. Internal members are defined in
     * include/memory/detail; the public header only keeps the interface declarations.
     */
    class SlotLayout
    {
    public:
        /** @brief 空布局；required_bytes() 为 0。 Empty layout; required_bytes() is 0. */
        SlotLayout();
        /**
         * @brief 根据 buffer 描述构造布局并校验其合法性。
         *        Construct a layout from buffer specs and validate them.
         * @throws common::Error 名称空/重复、大小非正、对齐非法或布局大小溢出。
         *                       Empty/duplicate name, non-positive size, invalid alignment, or
         *                       layout size overflow.
         */
        explicit SlotLayout(std::vector<BufferSpec> buffers);
        /** @brief 释放布局内部状态。 Release the layout's internal state. */
        ~SlotLayout();

        /**
         * @brief 拷贝布局（包含 buffer 描述与偏移计算信息）。
         *        Copy the layout (including buffer specs and offset computation).
         */
        SlotLayout(const SlotLayout& other);
        /** @brief 拷贝赋值布局。 Copy-assign the layout. */
        SlotLayout& operator=(const SlotLayout& other);
        /**
         * @brief 移动布局；源对象变为有效空布局。
         *        Move the layout; the source becomes a valid empty layout.
         */
        SlotLayout(SlotLayout&& other) noexcept;
        /**
         * @brief 移动赋值布局；覆盖前释放当前状态。
         *        Move-assign the layout; releases the current state before overwriting.
         */
        SlotLayout& operator=(SlotLayout&& other) noexcept;

        /**
         * @brief 返回全部 buffer 描述；空布局返回空 span。
         *        Return all buffer specs; an empty layout returns an empty span.
         */
        std::span<const BufferSpec> buffers() const noexcept;
        /** @brief 返回 buffer 数量。 Return the number of buffers. */
        std::size_t buffer_count() const noexcept;
        /**
         * @brief 返回布局所需的总字节数（含对齐填充）；空布局返回 0。
         *        Return total bytes required by the layout (including padding); 0 for empty layout.
         */
        std::size_t required_bytes() const noexcept;
        /**
         * @brief 返回布局中所有 buffer 的最大对齐要求；空布局返回 1。
         *        Return the maximum alignment among all buffers; 1 for empty layout.
         */
        std::size_t max_alignment() const noexcept;

        /**
         * @brief 按名称查找 buffer 下标。
         *        Find a buffer index by name.
         * @param name buffer 名称。 Buffer name.
         * @return 找到时返回下标，否则返回 std::nullopt。
         *         Index if found, otherwise std::nullopt.
         */
        std::optional<std::size_t> index_of(std::string_view name) const noexcept;
        /**
         * @brief 按下标返回 buffer 的字节偏移。
         *        Return a buffer's byte offset by index.
         * @param index buffer 下标。 Buffer index.
         * @return 相对整块布局起始地址的字节偏移。
         *         Byte offset from the base address of the whole layout.
         * @throws common::Error 下标越界。 Index out of range.
         */
        std::size_t offset_of(std::size_t index) const;
        /**
         * @brief 按名称返回 buffer 的字节偏移。
         *        Return a buffer's byte offset by name.
         * @param name buffer 名称。 Buffer name.
         * @return 相对整块布局起始地址的字节偏移。
         *         Byte offset from the base address of the whole layout.
         * @throws common::Error 名称不存在。 Name does not exist.
         */
        std::size_t offset_of(std::string_view name) const;

        /**
         * @brief 从可写整块 storage 中切出指定 buffer 的可写视图。
         *        Slice a writable view of the specified buffer from writable whole-block storage.
         * @param storage 至少 required_bytes() 且按 max_alignment() 对齐的整块存储。
         *                Whole-block storage of at least required_bytes(), aligned to
         *                max_alignment().
         * @param index buffer 下标。 Buffer index.
         * @return 指向该 buffer 起始地址、长度为 bytes 的可写视图。
         *         Writable view starting at the buffer address with length bytes.
         * @throws common::Error 下标越界、storage 过小或未按布局对齐。
         *                       Index out of range, storage too small, or storage not aligned to
         *                       the layout.
         */
        ByteSpan view(ByteSpan storage, std::size_t index) const;
        /**
         * @brief 从只读整块 storage 中切出指定 buffer 的只读视图。
         *        Slice a read-only view of the specified buffer from read-only whole-block storage.
         * @param storage 至少 required_bytes() 且按 max_alignment() 对齐的整块存储。
         *                Whole-block storage of at least required_bytes(), aligned to
         *                max_alignment().
         * @param index buffer 下标。 Buffer index.
         * @return 指向该 buffer 起始地址、长度为 bytes 的只读视图。
         *         Read-only view starting at the buffer address with length bytes.
         * @throws common::Error 下标越界、storage 过小或未按布局对齐。
         *                       Index out of range, storage too small, or storage not aligned to
         *                       the layout.
         */
        ConstByteSpan view(ConstByteSpan storage, std::size_t index) const;
        /**
         * @brief 按名称切出可写 buffer 视图。
         *        Slice a writable buffer view by name.
         * @param storage 至少 required_bytes() 且按 max_alignment() 对齐的整块存储。
         *                Whole-block storage of at least required_bytes(), aligned to
         *                max_alignment().
         * @param name buffer 名称。 Buffer name.
         * @return 对应的可写 buffer 视图。 Corresponding writable buffer view.
         * @throws common::Error 名称不存在、storage 过小或未按布局对齐。
         *                       Name does not exist, storage too small, or storage not aligned to
         *                       the layout.
         */
        ByteSpan view(ByteSpan storage, std::string_view name) const;
        /**
         * @brief 按名称切出只读 buffer 视图。
         *        Slice a read-only buffer view by name.
         * @param storage 至少 required_bytes() 且按 max_alignment() 对齐的整块存储。
         *                Whole-block storage of at least required_bytes(), aligned to
         *                max_alignment().
         * @param name buffer 名称。 Buffer name.
         * @return 对应的只读 buffer 视图。 Corresponding read-only buffer view.
         * @throws common::Error 名称不存在、storage 过小或未按布局对齐。
         *                       Name does not exist, storage too small, or storage not aligned to
         *                       the layout.
         */
        ConstByteSpan view(ConstByteSpan storage, std::string_view name) const;

    private:
        std::unique_ptr<detail::SlotLayoutState> state_;
    };

    class MemoryPool;

    /**
     * @brief 内存预留句柄，move-only RAII 对象。
     *        Memory reservation handle, a move-only RAII object.
     *
     * 析构或 reset() 时把整块内存归还给创建它的 MemoryPool。
     * 空句柄的 valid() 为 false，data() 为 nullptr，size()/alignment() 为 0，
     * bytes() 为空视图。约束：MemoryPool 生命周期必须长于所有由它创建的
     * MemoryReservation。
     * Returns the whole memory block to the creating MemoryPool on destruction or reset(). For an
     * empty handle, valid() is false, data() is nullptr, size()/alignment() are 0, and bytes() is
     * an empty view. Constraint: the MemoryPool must outlive all MemoryReservation objects it
     * creates.
     */
    class MemoryReservation
    {
    public:
        /** @brief 构造空句柄。 Construct an empty handle. */
        MemoryReservation() noexcept;
        /** @brief 归还持有的内存；空句柄为空操作。 Returns held memory; no-op for empty handle. */
        ~MemoryReservation();

        /**
         * @brief 移动构造：转移内存所有权，源句柄变为空。
         *        Move constructor: transfers memory ownership and empties the source handle.
         */
        MemoryReservation(MemoryReservation&& other) noexcept;
        /**
         * @brief 移动赋值：先归还当前内存，再接管源句柄。
         *        Move assignment: returns current memory, then takes over the source handle.
         */
        MemoryReservation& operator=(MemoryReservation&& other) noexcept;
        /**
         * @brief 禁止拷贝：预留句柄独占内存所有权。
         *        Copying is disabled: the reservation handle exclusively owns memory.
         */
        MemoryReservation(const MemoryReservation&) = delete;
        MemoryReservation& operator=(const MemoryReservation&) = delete;

        /** @brief 是否持有一块有效内存。 Whether a valid memory block is held. */
        bool valid() const noexcept;
        /**
         * @brief 返回预留内存的首地址；空句柄返回 nullptr。
         *        Return the base address of reserved memory; nullptr for empty handle.
         */
        void* data() noexcept;
        /**
         * @brief 返回预留内存的只读首地址；空句柄返回 nullptr。
         *        Return the const base address of reserved memory; nullptr for empty handle.
         */
        const void* data() const noexcept;
        /** @brief 返回预留字节数；空句柄返回 0。 Return reserved bytes; 0 for empty handle. */
        std::size_t size() const noexcept;
        /**
         * @brief 返回分配时的对齐值；空句柄返回 0。
         *        Return the allocation alignment; 0 for empty handle.
         */
        std::size_t alignment() const noexcept;

        /**
         * @brief 返回整块可写字节视图；空句柄返回空视图。
         *        Return a writable view of the whole block; empty view for empty handle.
         */
        ByteSpan bytes() noexcept;
        /**
         * @brief 返回整块只读字节视图；空句柄返回空视图。
         *        Return a read-only view of the whole block; empty view for empty handle.
         */
        ConstByteSpan bytes() const noexcept;

        /**
         * @brief 归还内存并清空句柄；无有效预留时为空操作。
         *        Return memory and clear the handle; no-op without a valid reservation.
         */
        void reset() noexcept;

    private:
        friend class MemoryPool;
        explicit MemoryReservation(std::unique_ptr<detail::MemoryReservationState> state) noexcept;
        std::unique_ptr<detail::MemoryReservationState> state_;
    };

    /**
     * @brief 内存池抽象：负责实际内存分配/回收与位置能力。
     *        Memory pool abstraction: handles actual allocation/deallocation and location
     *        capabilities.
     *
     * SlotPool 通过本接口一次性预留槽位 slab，并在析构时归还。
     * SlotPool reserves slot storage slabs in one call through this interface and returns them on
     * destruction.
     */
    class MemoryPool
    {
    public:
        /**
         * @brief 释放内存池；调用方须保证没有存活的 MemoryReservation。
         *        Destroy the memory pool; callers must ensure no MemoryReservation is alive.
         */
        virtual ~MemoryPool();
        /**
         * @brief 禁止拷贝：内存池持有独立的分配器与统计状态。
         *        Copying is disabled: the pool owns independent allocator and statistics state.
         */
        MemoryPool(const MemoryPool&) = delete;
        MemoryPool& operator=(const MemoryPool&) = delete;

        /**
         * @brief 预留一块指定大小和对齐的内存。
         *        Reserve a block of memory with the specified size and alignment.
         * @param bytes 需要的字节数，必须 > 0。 Requested bytes; must be > 0.
         * @param alignment 对齐要求，必须为 2 的幂；默认按 max_align_t 对齐。
         *                  Alignment requirement, a power of two; defaults to max_align_t
         * alignment.
         * @return 持有新内存的 MemoryReservation；成功预留才更新统计。
         *         MemoryReservation holding the new memory; statistics update only on success.
         * @throws common::Error bytes==0、alignment 非 2 的幂、底层抛出异常或返回空指针。
         *                       bytes==0, alignment not a power of two, or backend throws/returns
         *                       null.
         */
        MemoryReservation reserve(std::size_t bytes,
                                  std::size_t alignment = alignof(std::max_align_t));
        /**
         * @brief 返回当前内存池统计快照。
         *        Return the current memory pool statistics snapshot.
         */
        MemoryPoolStats stats() const noexcept;

        /**
         * @brief 当前池是否支持指定内存位置。
         *        Whether this pool supports the specified memory location.
         * @param location 待检查的存储位置。 Storage location to check.
         * @return 支持返回 true；默认只支持 Host。
         *         true if supported; defaults to Host only.
         */
        virtual bool supports(MemoryLocation location) const noexcept;

    protected:
        /** @brief 构造空内存池。 Construct an empty memory pool. */
        MemoryPool();

        /**
         * @brief 由派生类实现的实际分配。
         *        Actual allocation implemented by derived classes.
         * @param bytes 请求字节数。 Requested byte count.
         * @param alignment 请求对齐值。 Requested alignment.
         * @return 成功返回对齐内存首地址；失败可抛异常或返回 nullptr。
         *         Aligned base address on success; on failure may throw or return nullptr.
         */
        virtual void* allocate(std::size_t bytes, std::size_t alignment) = 0;
        /**
         * @brief 由派生类实现的实际回收；不得抛异常。
         *        Actual deallocation implemented by derived classes; must not throw.
         * @param ptr allocate 返回的地址。 Address returned by allocate.
         * @param bytes 分配时的字节数。 Byte count at allocation time.
         * @param alignment 分配时的对齐值。 Alignment at allocation time.
         */
        virtual void deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept = 0;

        /**
         * @brief 记录一次后端新分配（供派生类统计使用）。
         *        Record one new backend allocation (for derived-class statistics).
         */
        void record_backend_allocation() noexcept;
        /**
         * @brief 记录一次空闲块复用（供派生类统计使用）。
         *        Record one free-block reuse (for derived-class statistics).
         */
        void record_block_reuse() noexcept;

    private:
        friend class MemoryReservation;
        void release(void* ptr, std::size_t bytes, std::size_t alignment) noexcept;

        std::unique_ptr<detail::MemoryPoolState> state_;
    };

    /**
     * @brief 默认 host 内存池。
     *        Default host memory pool.
     *
     * 使用对齐 operator new/delete，并按 (bytes, alignment) 缓存复用已归还块。
     * 析构时释放已缓存块；未归还的 MemoryReservation 必须先于池销毁（与 std::pmr 约定一致）。
     * Uses aligned operator new/delete and caches returned blocks by (bytes, alignment) for
     * reuse. Releases cached blocks on destruction; outstanding MemoryReservation objects must be
     * destroyed before the pool (consistent with std::pmr conventions).
     */
    class HostMemoryPool final : public MemoryPool
    {
    public:
        /** @brief 创建空的 host 内存池。 Create an empty host memory pool. */
        HostMemoryPool();
        /**
         * @brief 释放所有缓存块；调用方须保证没有存活的 MemoryReservation。
         *        Release all cached blocks; callers must ensure no MemoryReservation is alive.
         */
        ~HostMemoryPool() override;

        /**
         * @brief 禁止拷贝：host 内存池独占空闲块缓存。
         *        Copying is disabled: the host memory pool exclusively owns its free-block cache.
         */
        HostMemoryPool(const HostMemoryPool&) = delete;
        HostMemoryPool& operator=(const HostMemoryPool&) = delete;

    protected:
        /**
         * @brief 优先复用同 (bytes, alignment) 缓存块，否则调用对齐 operator new。
         *        Prefer reusing a cached block with the same (bytes, alignment), otherwise call
         *        aligned operator new.
         */
        void* allocate(std::size_t bytes, std::size_t alignment) override;
        /**
         * @brief 将块放回空闲缓存，实际释放推迟到复用或池析构。
         *        Put the block back into the free cache; actual release is deferred until reuse or
         *        pool destruction.
         */
        void deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept override;

    private:
        std::unique_ptr<detail::HostMemoryPoolState> state_;
    };

} // namespace fluxel::memory
