add_library(yhflow_common STATIC
    src/common.cpp
)
add_library(yhflow::common ALIAS yhflow_common)

target_include_directories(yhflow_common PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/api"
)
target_compile_features(yhflow_common PUBLIC cxx_std_20)
yhflow_enable_warnings(yhflow_common)
