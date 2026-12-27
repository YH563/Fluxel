#include "common/common.hpp"

namespace fluxel::common {

    Error::Error(const std::string& message) : std::runtime_error(message) {}

} // namespace fluxel::common
