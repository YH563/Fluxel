find_package(GTest REQUIRED)

add_executable(test_common_queue test_common_queue.cpp)
target_link_libraries(test_common_queue PRIVATE fluxel::common GTest::gtest_main)
fluxel_enable_warnings(test_common_queue)

add_test(NAME test_common_queue COMMAND test_common_queue)

add_executable(test_memory test_memory.cpp)
target_link_libraries(test_memory PRIVATE fluxel::memory GTest::gtest_main)
fluxel_enable_warnings(test_memory)

add_test(NAME test_memory COMMAND test_memory)

add_executable(test_buffer test_buffer.cpp)
target_link_libraries(test_buffer PRIVATE fluxel::buffer GTest::gtest_main)
fluxel_enable_warnings(test_buffer)

add_test(NAME test_buffer COMMAND test_buffer)

add_executable(test_job test_job.cpp)
target_link_libraries(test_job PRIVATE fluxel::execution GTest::gtest_main)
fluxel_enable_warnings(test_job)

add_test(NAME test_job COMMAND test_job)

add_executable(test_job_pool test_job_pool.cpp)
target_link_libraries(test_job_pool PRIVATE fluxel::execution GTest::gtest_main)
fluxel_enable_warnings(test_job_pool)

add_test(NAME test_job_pool COMMAND test_job_pool)

add_executable(test_completion test_completion.cpp)
target_link_libraries(test_completion PRIVATE fluxel::execution GTest::gtest_main)
fluxel_enable_warnings(test_completion)

add_test(NAME test_completion COMMAND test_completion)

add_executable(test_cpu_lane test_cpu_lane.cpp)
target_link_libraries(test_cpu_lane PRIVATE fluxel::backend_cpu GTest::gtest_main)
fluxel_enable_warnings(test_cpu_lane)

add_test(NAME test_cpu_lane COMMAND test_cpu_lane)

add_executable(test_port test_port.cpp)
target_link_libraries(test_port PRIVATE fluxel::graph GTest::gtest_main)
fluxel_enable_warnings(test_port)

add_test(NAME test_port COMMAND test_port)

add_executable(test_node test_node.cpp)
target_link_libraries(test_node PRIVATE fluxel::graph GTest::gtest_main)
fluxel_enable_warnings(test_node)

add_test(NAME test_node COMMAND test_node)

add_executable(test_graph test_graph.cpp)
target_link_libraries(test_graph PRIVATE fluxel::graph fluxel::buffer fluxel::execution GTest::gtest_main)
fluxel_enable_warnings(test_graph)

add_test(NAME test_graph COMMAND test_graph)

add_executable(test_runtime test_runtime.cpp)
target_link_libraries(test_runtime PRIVATE fluxel::runtime fluxel::backend_cpu fluxel::graph fluxel::buffer fluxel::execution fluxel::memory fluxel::common GTest::gtest_main)
fluxel_enable_warnings(test_runtime)

add_test(NAME test_runtime COMMAND test_runtime)
