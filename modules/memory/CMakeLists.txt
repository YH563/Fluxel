add_library(yhflow_memory STATIC
    src/memory.cpp
)
add_library(yhflow::memory ALIAS yhflow_memory)

target_include_directories(yhflow_memory PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/api"
)
target_link_libraries(yhflow_memory PUBLIC yhflow::common)
target_compile_features(yhflow_memory PUBLIC cxx_std_20)
yhflow_enable_warnings(yhflow_memory)
