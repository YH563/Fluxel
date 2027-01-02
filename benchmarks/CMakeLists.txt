add_executable(bench_scheduler bench_scheduler.cpp)
target_link_libraries(bench_scheduler PRIVATE
    fluxel::runtime
    fluxel::backend_cpu
    fluxel::graph
    fluxel::buffer
    fluxel::execution
    fluxel::memory
    fluxel::common
)
fluxel_enable_warnings(bench_scheduler)
