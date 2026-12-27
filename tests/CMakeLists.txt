find_package(GTest REQUIRED)

add_executable(test_common_queue test_common_queue.cpp)
target_link_libraries(test_common_queue PRIVATE fluxel::common GTest::gtest_main)
fluxel_enable_warnings(test_common_queue)

add_test(NAME test_common_queue COMMAND test_common_queue)

add_executable(test_memory test_memory.cpp)
target_link_libraries(test_memory PRIVATE fluxel::memory GTest::gtest_main)
fluxel_enable_warnings(test_memory)

add_test(NAME test_memory COMMAND test_memory)

add_executable(test_runtime test_runtime.cpp)
target_link_libraries(test_runtime PRIVATE fluxel::runtime GTest::gtest_main)
target_include_directories(test_runtime PRIVATE "${CMAKE_SOURCE_DIR}/modules/runtime/include")
fluxel_enable_warnings(test_runtime)

add_test(NAME test_runtime COMMAND test_runtime)

add_executable(test_job test_job.cpp)
target_link_libraries(test_job PRIVATE fluxel::runtime GTest::gtest_main)
target_include_directories(test_job PRIVATE "${CMAKE_SOURCE_DIR}/modules/runtime/include")
fluxel_enable_warnings(test_job)

add_test(NAME test_job COMMAND test_job)

add_executable(test_job_pool test_job_pool.cpp)
target_link_libraries(test_job_pool PRIVATE fluxel::runtime GTest::gtest_main)
target_include_directories(test_job_pool PRIVATE "${CMAKE_SOURCE_DIR}/modules/runtime/include")
fluxel_enable_warnings(test_job_pool)

add_test(NAME test_job_pool COMMAND test_job_pool)

add_executable(test_job_queue test_job_queue.cpp)
target_link_libraries(test_job_queue PRIVATE fluxel::runtime GTest::gtest_main)
target_include_directories(test_job_queue PRIVATE "${CMAKE_SOURCE_DIR}/modules/runtime/include")
fluxel_enable_warnings(test_job_queue)

add_test(NAME test_job_queue COMMAND test_job_queue)
