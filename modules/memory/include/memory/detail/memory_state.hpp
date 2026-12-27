// Fluxel memory 模块内部状态定义；仅本模块 src/ 可见，不属于公开接口。
// Fluxel memory module internal state definitions; visible only to this module's src/ and not
// part of the public interface.
#pragma once

#include "memory/memory.hpp"

#include <cstddef>
#include <mutex>
#include <vector>

namespace fluxel::memory::detail {

    /**
     * @brief SlotLayout 的内部实现状态；由 SlotLayout 独占。
     *        Internal implementation state of SlotLayout; owned exclusively by SlotLayout.
     */
    struct SlotLayoutState
    {
        std::vector<BufferSpec> buffers; ///< 按声明顺序保存的 buffer 描述。 Buffer specs in
                                         ///< declaration order.
        std::vector<std::size_t> offsets; ///< 各 buffer 相对布局起始地址的字节偏移。 Byte
                                          ///< offsets of buffers from the layout base address.
        std::size_t required_bytes = 0; ///< 对齐后的整块布局字节数。 Aligned total layout
                                        ///< bytes.
        std::size_t max_alignment = 1; ///< 所有 buffer 的最大对齐要求。 Maximum alignment
                                       ///< among all buffers.
    };

    /**
     * @brief MemoryReservation 的内部状态；state 存在即表示句柄非空且持有内存。
     *        Internal state of MemoryReservation; a present state means the handle is non-empty
     *        and holds memory.
     */
    struct MemoryReservationState
    {
        MemoryPool* pool = nullptr; ///< 创建该预留的内存池，生命周期长于本状态。 Memory pool
                                    ///< that created the reservation; outlives this state.
        void* data = nullptr;      ///< 底层内存首地址。 Base address of underlying memory.
        std::size_t size = 0;      ///< 预留字节数。 Reserved bytes.
        std::size_t alignment = 0; ///< 预留对齐值。 Reserved alignment.
    };

    /**
     * @brief MemoryPool 的共享统计状态；所有访问通过 mutex 保护。
     *        Shared statistics state of MemoryPool; all access is protected by mutex.
     */
    struct MemoryPoolState
    {
        mutable std::mutex mutex; ///< 保护 stats 的互斥量。 Mutex protecting stats.
        MemoryPoolStats stats{};  ///< 当前统计快照。 Current statistics snapshot.
    };

    /**
     * @brief HostMemoryPool 的空闲块缓存状态。
     *        Free-block cache state of HostMemoryPool.
     */
    struct HostMemoryPoolState
    {
        /**
         * @brief 一个可复用的空闲块；按 (bytes, alignment) 精确匹配。
         *        A reusable free block; matched exactly by (bytes, alignment).
         */
        struct FreeBlock
        {
            void* ptr = nullptr;   ///< 底层内存首地址。 Base address of underlying memory.
            std::size_t bytes = 0; ///< 分配时的字节数。 Bytes at allocation time.
            std::size_t alignment = 0; ///< 分配时的对齐值。 Alignment at allocation time.
        };

        std::mutex mutex;                   ///< 保护 free_blocks 的互斥量。 Mutex protecting
                                            ///< free_blocks.
        std::vector<FreeBlock> free_blocks; ///< 已归还但尚未释放或复用的块。 Returned blocks not
                                            ///< yet released or reused.
    };

} // namespace fluxel::memory::detail
