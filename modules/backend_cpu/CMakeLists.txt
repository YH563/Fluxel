add_library(fluxel_backend_cpu STATIC
    src/cpu_lane.cpp
)
add_library(fluxel::backend_cpu ALIAS fluxel_backend_cpu)

target_include_directories(fluxel_backend_cpu
    PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/api"
)
target_link_libraries(fluxel_backend_cpu PUBLIC
    fluxel::execution
    fluxel::common
)
target_compile_features(fluxel_backend_cpu PUBLIC cxx_std_20)
fluxel_enable_warnings(fluxel_backend_cpu)
