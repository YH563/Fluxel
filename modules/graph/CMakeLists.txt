add_library(fluxel_graph STATIC
    src/graph.cpp
)
add_library(fluxel::graph ALIAS fluxel_graph)

target_include_directories(fluxel_graph
    PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/api"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(fluxel_graph PUBLIC
    fluxel::common
    fluxel::memory
    fluxel::execution
)
target_compile_features(fluxel_graph PUBLIC cxx_std_20)
fluxel_enable_warnings(fluxel_graph)
