// Fluxel memory 内部工具；不通过 api/ 暴露。 Fluxel memory internal utilities; not exposed via
// api/.
#pragma once

#include "common/common.hpp"

#include <cstddef>
#include <limits>

namespace fluxel::memory::detail {

    /// 判断非零 2 的幂。 Non-zero power-of-two check.
    constexpr bool is_power_of_two(std::size_t value) noexcept
    {
        return value != 0 && (value & (value - 1)) == 0;
    }

    /// 向上对齐并检查溢出；非法对齐或溢出抛 Error。
    /// Rounds up to alignment and checks overflow; throws Error on invalid alignment or overflow.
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

    /// 加法并检查溢出。 Adds and checks overflow.
    inline std::size_t checked_add(std::size_t lhs, std::size_t rhs)
    {
        const std::size_t max = std::numeric_limits<std::size_t>::max();
        if (lhs > max - rhs) {
            throw common::Error("layout size overflow");
        }
        return lhs + rhs;
    }

} // namespace fluxel::memory::detail
