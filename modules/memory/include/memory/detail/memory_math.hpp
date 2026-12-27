// Fluxel memory 模块内部实现工具；不通过 api/ 暴露，不属于公开接口。
// Fluxel memory module internal implementation utilities; not exposed via api/ and not public.
#pragma once

#include "common/common.hpp"

#include <cstddef>
#include <limits>

namespace fluxel::memory::detail {

    /**
     * @brief 内部工具：判断非零 2 的幂。
     *        Internal utility: check for a non-zero power of two.
     */
    constexpr bool is_power_of_two(std::size_t value) noexcept
    {
        return value != 0 && (value & (value - 1)) == 0;
    }

    /**
     * @brief 内部工具：向上取整到 alignment，并检查溢出。
     *        Internal utility: round up to alignment and check for overflow.
     */
    inline std::size_t checked_align_up(std::size_t value, std::size_t alignment)
    {
        if (!is_power_of_two(alignment)) {
            throw common::Error("alignment must be a non-zero power of two");
        }
        const std::size_t max = std::numeric_limits<std::size_t>::max();
        if (value > max - (alignment - 1)) {
            throw common::Error("layout size overflow while aligning");
        }
        return (value + alignment - 1) & ~(alignment - 1);
    }

    /**
     * @brief 内部工具：加法并检查溢出。
     *        Internal utility: add and check for overflow.
     */
    inline std::size_t checked_add(std::size_t lhs, std::size_t rhs)
    {
        const std::size_t max = std::numeric_limits<std::size_t>::max();
        if (lhs > max - rhs) {
            throw common::Error("layout size overflow");
        }
        return lhs + rhs;
    }

} // namespace fluxel::memory::detail
