add_library(yhflow_runtime STATIC
    src/runtime.cpp
)
add_library(yhflow::runtime ALIAS yhflow_runtime)

target_include_directories(yhflow_runtime PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/api"
)
target_link_libraries(yhflow_runtime PUBLIC
    yhflow::graph
    yhflow::memory
    yhflow::common
)
target_compile_features(yhflow_runtime PUBLIC cxx_std_20)
yhflow_enable_warnings(yhflow_runtime)
