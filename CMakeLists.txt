cmake_minimum_required(VERSION 3.24)

project(Fluxel VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
endif()

function(fluxel_enable_warnings target)
    if(MSVC)
        target_compile_options(${target} PRIVATE /W4 /permissive-)
    else()
        target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic)
    endif()
endfunction()

add_subdirectory(modules/common)
add_subdirectory(modules/graph)
add_subdirectory(modules/memory)
add_subdirectory(modules/buffer)
add_subdirectory(modules/execution)
add_subdirectory(modules/backend_cpu)
add_subdirectory(modules/runtime)

option(FLUXEL_BUILD_BENCHMARKS "Build benchmark executables" OFF)
if(FLUXEL_BUILD_BENCHMARKS)
    add_subdirectory(benchmarks)
endif()

include(CTest)
if(BUILD_TESTING)
    add_subdirectory(tests)
endif()

# 生成 compile_commands.json，并在项目根创建符号链接，供 clangd 直接读取真实编译参数。
# Generate compile_commands.json and create a root symlink so clangd sees real compile arguments.
if(CMAKE_EXPORT_COMPILE_COMMANDS AND UNIX)
    set(FLUXEL_COMPILE_COMMANDS "${CMAKE_BINARY_DIR}/compile_commands.json")
    set(FLUXEL_COMPILE_COMMANDS_LINK "${CMAKE_SOURCE_DIR}/compile_commands.json")

    file(REMOVE "${FLUXEL_COMPILE_COMMANDS_LINK}")
    file(CREATE_LINK "${FLUXEL_COMPILE_COMMANDS}" "${FLUXEL_COMPILE_COMMANDS_LINK}" SYMBOLIC)
endif()
