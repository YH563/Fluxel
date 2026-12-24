add_library(yhflow_graph STATIC
    src/graph.cpp
)
add_library(yhflow::graph ALIAS yhflow_graph)

target_include_directories(yhflow_graph PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/api"
)
target_link_libraries(yhflow_graph PUBLIC yhflow::common)
target_compile_features(yhflow_graph PUBLIC cxx_std_20)
yhflow_enable_warnings(yhflow_graph)
