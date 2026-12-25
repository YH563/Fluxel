add_library(fluxel_memory STATIC
    src/memory.cpp
)
add_library(fluxel::memory ALIAS fluxel_memory)

target_include_directories(fluxel_memory PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/api"
)
target_link_libraries(fluxel_memory PUBLIC fluxel::common)
target_compile_features(fluxel_memory PUBLIC cxx_std_20)
fluxel_enable_warnings(fluxel_memory)
