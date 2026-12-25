#pragma once

#include <stdexcept>
#include <string>

namespace fluxel::common {

    /**
     * @brief Fluxel 公共异常类型；所有显式校验/资源错误统一抛出该异常。
     */
    class Error : public std::runtime_error
    {
    public:
        explicit Error(const std::string& message) : std::runtime_error(message) {}
    };

} // namespace fluxel::common
