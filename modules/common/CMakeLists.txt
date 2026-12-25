add_library(fluxel_common STATIC
    src/common.cpp
)
add_library(fluxel::common ALIAS fluxel_common)

target_include_directories(fluxel_common
    PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/api"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_compile_features(fluxel_common PUBLIC cxx_std_20)
fluxel_enable_warnings(fluxel_common)
