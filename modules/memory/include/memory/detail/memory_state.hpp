// Fluxel memory 模块内部状态定义；仅本模块 src/ 可见，不属于公开接口。
#pragma once

#include <memory/memory.hpp>

#include <cstddef>
#include <mutex>
#include <vector>

namespace fluxel::memory::detail {

    /** @brief SlotLayout 的内部实现状态；由 SlotLayout 独占。 */
    struct SlotLayoutState
    {
        std::vector<BufferSpec> buffers;  ///< 按声明顺序保存的 buffer 描述。
        std::vector<std::size_t> offsets; ///< 各 buffer 相对布局起始地址的字节偏移。
        std::size_t required_bytes = 0;   ///< 对齐后的整块布局字节数。
        std::size_t max_alignment = 1;    ///< 所有 buffer 的最大对齐要求。
    };

    /** @brief MemoryReservation 的内部状态；state 存在即表示句柄非空且持有内存。 */
    struct MemoryReservationState
    {
        MemoryPool* pool = nullptr; ///< 创建该预留的内存池，生命周期长于本状态。
        void* data = nullptr;       ///< 底层内存首地址。
        std::size_t size = 0;       ///< 预留字节数。
        std::size_t alignment = 0;  ///< 预留对齐值。
    };

    /** @brief MemoryPool 的共享统计状态；所有访问通过 mutex 保护。 */
    struct MemoryPoolState
    {
        mutable std::mutex mutex; ///< 保护 stats 的互斥量。
        MemoryPoolStats stats{};  ///< 当前统计快照。
    };

    /** @brief HostMemoryPool 的空闲块缓存状态。 */
    struct HostMemoryPoolState
    {
        /** @brief 一个可复用的空闲块；按 (bytes, alignment) 精确匹配。 */
        struct FreeBlock
        {
            void* ptr = nullptr;       ///< 底层内存首地址。
            std::size_t bytes = 0;     ///< 分配时的字节数。
            std::size_t alignment = 0; ///< 分配时的对齐值。
        };

        std::mutex mutex;                   ///< 保护 free_blocks 的互斥量。
        std::vector<FreeBlock> free_blocks; ///< 已归还但尚未释放或复用的块。
    };

} // namespace fluxel::memory::detail
