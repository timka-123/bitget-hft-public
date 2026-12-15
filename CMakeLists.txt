cmake_minimum_required(VERSION 3.28)

project(HFT VERSION 26.11.26 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(ENABLE_SANITIZERS "Enable ASan and UBSan for test targets" OFF)
option(ENABLE_TSAN "Enable ThreadSanitizer for ring_buffer_test (cannot be combined with ENABLE_SANITIZERS)" OFF)

find_package(Threads REQUIRED)

add_compile_options("$<$<COMPILE_LANGUAGE:CXX>:-Wall;-Wextra;-Wpedantic>")

# Header-only модуль обработчика WebSocket-фреймов.
add_library(frame_handler INTERFACE)
target_include_directories(frame_handler INTERFACE
    "${CMAKE_CURRENT_SOURCE_DIR}/bitget_emulator"
)

# Header-only SPSC-кольцевой буфер и обработка фреймов прямо в его памяти.
add_library(ring_buffer INTERFACE)
target_include_directories(ring_buffer INTERFACE
    "${CMAKE_CURRENT_SOURCE_DIR}/bitget_emulator"
)

set(BITGET_DATA_PATH "${CMAKE_CURRENT_SOURCE_DIR}/bitget_emulator/bitget.bin")

# Эмулятор потока.
add_executable(emulator bitget_emulator/emulator.cpp)
target_link_libraries(emulator PRIVATE frame_handler)
target_compile_options(emulator PRIVATE -O3)
target_compile_definitions(emulator PRIVATE BITGET_DATA_FILE="${BITGET_DATA_PATH}")

# Эмулятор с SPSC-кольцевым буфером между Producer и WebSocket Consumer.
add_executable(emulator_ring_buffer bitget_emulator/emulator_ring_buffer.cpp)
target_link_libraries(emulator_ring_buffer PRIVATE frame_handler ring_buffer Threads::Threads)
target_compile_options(emulator_ring_buffer PRIVATE -O3)
target_compile_definitions(emulator_ring_buffer PRIVATE BITGET_DATA_FILE="${BITGET_DATA_PATH}")

# Микробенчмарк
find_package(benchmark REQUIRED)
add_executable(benchmark bitget_emulator/benchmark.cpp)
target_link_libraries(benchmark PRIVATE frame_handler benchmark::benchmark_main)
target_compile_options(benchmark PRIVATE -O3)
target_compile_definitions(benchmark PRIVATE BITGET_DATA_FILE="${BITGET_DATA_PATH}")

# Тесты.
include(CTest)

if(BUILD_TESTING)
    find_package(GTest REQUIRED)
    include(GoogleTest)

    add_executable(frame_handler_test bitget_emulator/frame_handler_test.cpp)
    target_link_libraries(frame_handler_test PRIVATE frame_handler GTest::gtest_main)
    target_compile_definitions(frame_handler_test PRIVATE BITGET_DATA_FILE="${BITGET_DATA_PATH}")

    if(ENABLE_SANITIZERS)
        target_compile_options(frame_handler_test PRIVATE -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer)
        target_link_options(frame_handler_test PRIVATE -fsanitize=address,undefined)
    else()
        target_compile_options(frame_handler_test PRIVATE -O3)
    endif()

    gtest_discover_tests(frame_handler_test)

    # Тесты кольцевого буфера: заворот, сшивка фрейма на границе, два потока.
    add_executable(ring_buffer_test bitget_emulator/ring_buffer_test.cpp)
    target_link_libraries(ring_buffer_test PRIVATE frame_handler ring_buffer GTest::gtest_main Threads::Threads)
    target_compile_definitions(ring_buffer_test PRIVATE BITGET_DATA_FILE="${BITGET_DATA_PATH}")

    if(ENABLE_TSAN)
        target_compile_options(ring_buffer_test PRIVATE -O1 -g -fsanitize=thread -fno-omit-frame-pointer)
        target_link_options(ring_buffer_test PRIVATE -fsanitize=thread)
    elseif(ENABLE_SANITIZERS)
        target_compile_options(ring_buffer_test PRIVATE -O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer)
        target_link_options(ring_buffer_test PRIVATE -fsanitize=address,undefined)
    else()
        target_compile_options(ring_buffer_test PRIVATE -O3)
    endif()

    gtest_discover_tests(ring_buffer_test)
endif()

# Bitget WebSocket клиент.
set(Boost_USE_STATIC_LIBS ON)
set(Boost_USE_STATIC_RUNTIME ON)

find_package(Boost 1.90 CONFIG REQUIRED)

add_executable(run source/main.cpp)
target_compile_options(run PRIVATE -O3 -march=native)
target_link_libraries(run PRIVATE frame_handler ring_buffer Boost::headers)

find_package(Botan 3 CONFIG QUIET)
if(Botan_FOUND)
    target_link_libraries(run PRIVATE Botan::Botan)
else()
    set(BOTAN_LOCAL_DIR "/opt/botan-3" CACHE PATH "Path to local Botan 3 installation")
    if(NOT EXISTS "${BOTAN_LOCAL_DIR}/include/botan-3" OR NOT EXISTS "${BOTAN_LOCAL_DIR}/lib/libbotan-3.a")
        message(FATAL_ERROR "Botan 3 not found via find_package and not found in BOTAN_LOCAL_DIR=${BOTAN_LOCAL_DIR}")
    endif()
    target_include_directories(run PRIVATE "${BOTAN_LOCAL_DIR}/include/botan-3")
    target_link_libraries(run PRIVATE "${BOTAN_LOCAL_DIR}/lib/libbotan-3.a")
endif()
