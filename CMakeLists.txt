cmake_minimum_required(VERSION 3.20)
project(MemKV LANGUAGES CXX)

find_package(Threads REQUIRED)

add_library(memkv_core src/cache.cpp src/recover.cpp src/wal.cpp)
target_include_directories(memkv_core PUBLIC include third-party)
target_compile_features(memkv_core PUBLIC cxx_std_17)
target_link_libraries(memkv_core PUBLIC Threads::Threads)

add_executable(cache_server src/main.cpp src/server.cpp src/ttl.cpp)
target_link_libraries(cache_server PRIVATE memkv_core)
if(WIN32)
    target_link_libraries(cache_server PRIVATE ws2_32 crypt32)
endif()

include(CTest)
if(BUILD_TESTING)
    add_executable(recovery_tests tests/eviction_recovery.cpp)
    target_link_libraries(recovery_tests PRIVATE memkv_core)
    add_test(NAME recovery COMMAND recovery_tests)
endif()
