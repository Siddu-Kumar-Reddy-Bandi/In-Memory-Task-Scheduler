cmake_minimum_required(VERSION 3.16)
project(task_scheduler VERSION 1.0.0 LANGUAGES CXX)

if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
endif()

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

option(ENABLE_TSAN "Enable ThreadSanitizer for race detection (Linux/Clang/GCC)" OFF)

add_library(scheduler_core STATIC
    src/wal.cpp
    src/task_scheduler.cpp
)
target_include_directories(scheduler_core PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_link_libraries(scheduler_core PUBLIC Threads::Threads)

if(MSVC)
    target_compile_options(scheduler_core PRIVATE /W4)
else()
    target_compile_options(scheduler_core PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(ENABLE_TSAN AND NOT MSVC)
    target_compile_options(scheduler_core PUBLIC -fsanitize=thread -g)
    target_link_options(scheduler_core PUBLIC -fsanitize=thread)
endif()

include(FetchContent)
FetchContent_Declare(
    googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.15.2.zip
)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

enable_testing()
include(GoogleTest)

add_executable(test_scheduler tests/test_scheduler.cpp)
target_link_libraries(test_scheduler PRIVATE scheduler_core GTest::gtest_main)
gtest_discover_tests(test_scheduler)

add_executable(benchmark_scheduler benchmarks/benchmark_scheduler.cpp)
target_link_libraries(benchmark_scheduler PRIVATE scheduler_core)

add_executable(bookmyshow_demo examples/bookmyshow_demo.cpp)
target_link_libraries(bookmyshow_demo PRIVATE scheduler_core)
