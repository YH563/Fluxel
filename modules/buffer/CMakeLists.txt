add_library(fluxel_buffer STATIC
    src/slot.cpp
    src/slot_pool.cpp
)
add_library(fluxel::buffer ALIAS fluxel_buffer)

target_include_directories(fluxel_buffer
    PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/api"
    PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/include"
)
target_link_libraries(fluxel_buffer PUBLIC
    fluxel::memory
    fluxel::common
)
target_compile_features(fluxel_buffer PUBLIC cxx_std_20)
fluxel_enable_warnings(fluxel_buffer)
