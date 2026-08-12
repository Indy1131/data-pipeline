cmake_minimum_required(VERSION 3.20)
project(ddp LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(DDP_ENABLE_AVX2 "Enable AVX2 codegen" ON)

add_library(ddp_core
  src/mmap_reader.cpp
  src/simd_parser.cpp
)
target_include_directories(ddp_core PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/include
)
target_compile_options(ddp_core PRIVATE
  -Wall -Wextra -Wpedantic
)
if(DDP_ENABLE_AVX2)
  target_compile_options(ddp_core PUBLIC -mavx2)
  target_compile_definitions(ddp_core PUBLIC DDP_HAS_AVX2=1)
endif()

add_executable(generate_telemetry tools/generate_telemetry.cpp)
target_link_libraries(generate_telemetry PRIVATE ddp_core)
target_compile_options(generate_telemetry PRIVATE -Wall -Wextra -Wpedantic)

add_executable(verify_mmap tools/verify_mmap.cpp)
target_link_libraries(verify_mmap PRIVATE ddp_core)
target_compile_options(verify_mmap PRIVATE -Wall -Wextra -Wpedantic)

find_package(Threads REQUIRED)

add_executable(latency_bench bench/latency_bench.cpp)
target_link_libraries(latency_bench PRIVATE ddp_core Threads::Threads)
target_compile_options(latency_bench PRIVATE -Wall -Wextra -Wpedantic)

add_executable(ring_buffer_smoke tools/ring_buffer_smoke.cpp)
target_link_libraries(ring_buffer_smoke PRIVATE ddp_core Threads::Threads)
target_compile_options(ring_buffer_smoke PRIVATE -Wall -Wextra -Wpedantic)

add_executable(throughput_bench bench/throughput_bench.cpp)
target_link_libraries(throughput_bench PRIVATE ddp_core Threads::Threads)
target_compile_options(throughput_bench PRIVATE -Wall -Wextra -Wpedantic)

add_executable(pipeline apps/pipeline_main.cpp)
target_link_libraries(pipeline PRIVATE ddp_core Threads::Threads)
target_compile_options(pipeline PRIVATE -Wall -Wextra -Wpedantic)

message(STATUS "DDP build type: ${CMAKE_BUILD_TYPE}")
message(STATUS "DDP AVX2 enabled: ${DDP_ENABLE_AVX2}")
