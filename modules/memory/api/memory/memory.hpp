#pragma once

#include "common/common.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <type_traits>

namespace fluxel::memory {

    /// 可写字节视图。 Writable byte view.
    using ByteSpan = std::span<std::byte>;
    /// 只读字节视图。 Read-only byte view.
    using ConstByteSpan = std::span<const std::byte>;

    /// 带类型可写视图；仅表示布局，不管理生命周期。 Typed writable view; layout only, no lifetime
    /// management.
    template <typename T> using TypedSpan = std::span<T>;
    /// 带类型只读视图；仅表示布局，不管理生命周期。 Typed read-only view; layout only, no lifetime
    /// management.
    template <typename T> using ConstTypedSpan = std::span<const T>;

    /// 将字节视图转为 T 视图；校验大小与对齐，失败抛 Error。
    /// Cast bytes to TypedSpan<T>; validates size/alignment, throws Error.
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

    /// 将只读字节视图转为 T 视图；校验大小与对齐，失败抛 Error。
    /// Cast bytes to ConstTypedSpan<T>; validates size/alignment, throws Error.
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

    /// 槽位内存位置；HostMemoryPool 仅支持 Host。 Slot memory location; HostMemoryPool supports
    /// Host only.
    enum class MemoryLocation
    {
        Host, ///< 普通主机内存。 Ordinary host memory.
        Pinned, ///< 锁页主机内存，供设备直接访问。 Pinned host memory for direct device access.
        Device ///< 设备显存。 Device memory.
    };

    /// 单个槽位的数据布局；单块连续区域。 Single-slot data layout; one contiguous region.
    struct Layout
    {
        std::size_t bytes = 0; ///< 槽位数据字节数；0 表示空布局。 Slot bytes; 0 for empty.
        std::size_t alignment = alignof(std::max_align_t); ///< 2 的幂。 Power of two.
        MemoryLocation location = MemoryLocation::Host;

        bool empty() const noexcept { return bytes == 0; }
        bool operator==(const Layout&) const noexcept = default;
    };

    /// 从固定大小类型推导单块槽位布局。 Derive single-slot layout from a fixed-size type.
    template <typename T> Layout layout_of() noexcept
    {
        static_assert(std::is_trivially_copyable_v<T>,
                      "layout_of<T> requires trivially copyable T");
        return Layout{sizeof(T), alignof(T), MemoryLocation::Host};
    }

    /// 内存池统计快照（线程安全）。 Thread-safe statistics snapshot of a MemoryPool.
    struct MemoryPoolStats
    {
        std::size_t active_reservations = 0;
        std::size_t active_bytes = 0;
        std::size_t peak_active_bytes = 0;
        std::uint64_t total_reservations = 0;
        std::uint64_t backend_allocations = 0;
        std::uint64_t reused_blocks = 0;
    };

    namespace detail {
        struct MemoryReservationState;
        struct MemoryPoolState;
        struct HostMemoryPoolState;
    } // namespace detail

    class MemoryPool;

    /// 内存预留句柄（move-only RAII）；析构/reset 归还给创建它的 MemoryPool，池须长于句柄。
    /// Move-only RAII handle; returns memory on destroy/reset; pool must outlive it.
    class MemoryReservation
    {
    public:
        /// 构造空句柄。 Constructs an empty handle.
        MemoryReservation() noexcept;
        /// 归还内存；空句柄无操作。 Returns memory; no-op when empty.
        ~MemoryReservation();

        /// 移动所有权；源句柄变空。 Transfers ownership; source becomes empty.
        MemoryReservation(MemoryReservation&& other) noexcept;
        /// 先归还当前内存再接管源句柄。 Returns current memory, then takes over source.
        MemoryReservation& operator=(MemoryReservation&& other) noexcept;
        /// 禁止拷贝：独占内存所有权。 Non-copyable: owns memory exclusively.
        MemoryReservation(const MemoryReservation&) = delete;
        MemoryReservation& operator=(const MemoryReservation&) = delete;

        bool valid() const noexcept;
        void* data() noexcept;
        const void* data() const noexcept;
        std::size_t size() const noexcept;
        std::size_t alignment() const noexcept;

        ByteSpan bytes() noexcept;
        ConstByteSpan bytes() const noexcept;

        /// 归还内存并清空句柄；空句柄无操作。 Returns memory and clears handle; no-op when empty.
        void reset() noexcept;

    private:
        friend class MemoryPool;
        explicit MemoryReservation(std::unique_ptr<detail::MemoryReservationState> state) noexcept;
        std::unique_ptr<detail::MemoryReservationState> state_;
    };

    /// 内存池抽象；负责分配/回收与位置能力。 Memory pool abstraction for allocation and location
    /// support.
    class MemoryPool
    {
    public:
        /// 析构前须释放所有 MemoryReservation。 No MemoryReservation may outlive the pool.
        virtual ~MemoryPool();
        /// 禁止拷贝：持有独立分配器与统计状态。 Non-copyable: owns allocator and stats state.
        MemoryPool(const MemoryPool&) = delete;
        MemoryPool& operator=(const MemoryPool&) = delete;

        /// 预留对齐内存；bytes 须 > 0、alignment 为 2 的幂，非法/失败抛 Error。
        /// Reserve aligned memory; bytes > 0, alignment a power of two, else/on failure throws
        /// Error.
        MemoryReservation reserve(std::size_t bytes,
                                  std::size_t alignment = alignof(std::max_align_t));
        /// 返回统计快照。 Returns a statistics snapshot.
        MemoryPoolStats stats() const noexcept;

        /// 是否支持该内存位置；默认仅 Host。 Whether the location is supported; Host only by
        /// default.
        virtual bool supports(MemoryLocation location) const noexcept;

    protected:
        /// 构造空内存池。 Constructs an empty memory pool.
        MemoryPool();

        /// 衍生类实现的实际分配；失败可抛异常或返回 nullptr。 Derived-class allocation; may throw
        /// or return nullptr.
        virtual void* allocate(std::size_t bytes, std::size_t alignment) = 0;
        /// 衍生类实现的实际回收；不得抛异常。 Derived-class deallocation; must not throw.
        virtual void deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept = 0;

        /// 记录一次后端新分配。 Records one backend allocation.
        void record_backend_allocation() noexcept;
        /// 记录一次空闲块复用。 Records one free-block reuse.
        void record_block_reuse() noexcept;

    private:
        friend class MemoryReservation;
        void release(void* ptr, std::size_t bytes, std::size_t alignment) noexcept;

        std::unique_ptr<detail::MemoryPoolState> state_;
    };

    /// 默认 host 内存池：对齐 new/delete，并按 (bytes, alignment) 缓存复用已归还块。
    /// Default host pool: aligned new/delete, caches returned blocks by (bytes, alignment).
    class HostMemoryPool final : public MemoryPool
    {
    public:
        /// 创建空 host 内存池。 Creates an empty host pool.
        HostMemoryPool();
        /// 释放所有缓存块；不得有存活 Reservation。 Releases cached blocks; no live reservations
        /// allowed.
        ~HostMemoryPool() override;

        /// 禁止拷贝：独占空闲块缓存。 Non-copyable: owns the free-block cache.
        HostMemoryPool(const HostMemoryPool&) = delete;
        HostMemoryPool& operator=(const HostMemoryPool&) = delete;

    protected:
        /// 优先复用同 (bytes, alignment) 缓存块，否则对齐 operator new。 Reuses matching cached
        /// block, else aligned operator new.
        void* allocate(std::size_t bytes, std::size_t alignment) override;
        /// 归还块放入缓存，实际释放推迟到复用或析构。 Caches block; actual release deferred until
        /// reuse or destruction.
        void deallocate(void* ptr, std::size_t bytes, std::size_t alignment) noexcept override;

    private:
        std::unique_ptr<detail::HostMemoryPoolState> state_;
    };

} // namespace fluxel::memory
