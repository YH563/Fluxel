add_library(fluxel_runtime STATIC
    src/runtime.cpp
    src/job.cpp
    src/job_pool.cpp
    src/job_queue.cpp
    src/slot.cpp
    src/slot_pool.cpp
)
add_library(fluxel::runtime ALIAS fluxel_runtime)

target_include_directories(fluxel_runtime
    PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/api"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(fluxel_runtime PUBLIC
    fluxel::graph
    fluxel::memory
    fluxel::common
)
target_compile_features(fluxel_runtime PUBLIC cxx_std_20)
fluxel_enable_warnings(fluxel_runtime)
