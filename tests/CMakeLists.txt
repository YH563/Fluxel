find_package(GTest REQUIRED)

add_executable(test_memory test_memory.cpp)
target_link_libraries(test_memory PRIVATE fluxel::memory GTest::gtest_main)
fluxel_enable_warnings(test_memory)

add_test(NAME test_memory COMMAND test_memory)

add_executable(test_runtime test_runtime.cpp)
target_link_libraries(test_runtime PRIVATE fluxel::runtime GTest::gtest_main)
fluxel_enable_warnings(test_runtime)

add_test(NAME test_runtime COMMAND test_runtime)
