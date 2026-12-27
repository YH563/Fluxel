add_library(fluxel_execution STATIC
    src/completion.cpp
    src/job.cpp
    src/job_pool.cpp
    src/job_queue.cpp
)
add_library(fluxel::execution ALIAS fluxel_execution)

target_include_directories(fluxel_execution
    PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/api"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(fluxel_execution PUBLIC
    fluxel::buffer
    fluxel::memory
    fluxel::common
)
target_compile_features(fluxel_execution PUBLIC cxx_std_20)
fluxel_enable_warnings(fluxel_execution)
