cmake_minimum_required(VERSION 3.24)
project(RaftKV LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

include(FetchContent)
set(INSTALL_GTEST OFF)
set(BUILD_GMOCK OFF)
FetchContent_Declare(
    googletest
    URL https://codeload.github.com/google/googletest/tar.gz/refs/tags/v1.15.2
    URL_HASH SHA256=7b42b4d6ed48810c5362c265a17faebe90dc2373c885e5216439d37927f02926
)
FetchContent_MakeAvailable(googletest)

enable_testing()
include(GoogleTest)
add_library(raftkv_core raft/node.cpp storage/wal.cpp storage/disk_file.cpp storage/replica.cpp kv/machine.cpp kv/service.cpp server/resp.cpp transport/wire.cpp transport/tcp.cpp)
target_include_directories(raftkv_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
add_executable(raftkv_tests
    tests/smoke_test.cpp
    tests/resp_test.cpp
    tests/conformance_test.cpp
    tests/wire_test.cpp
    tests/transport_test.cpp
    tests/node_test.cpp
    tests/election_test.cpp
    tests/replication_test.cpp
    tests/wal_test.cpp
    tests/ordering_test.cpp
    tests/kv_test.cpp
    tests/read_test.cpp
    tests/checker_test.cpp
    tests/history_test.cpp
    tests/snapshot_test.cpp
    tools/linearizable.cpp
)
target_link_libraries(raftkv_tests PRIVATE raftkv_core GTest::gtest_main)
gtest_discover_tests(raftkv_tests TEST_FILTER "-Election.SeededSafety:History.*" PROPERTIES LABELS fast)
gtest_discover_tests(raftkv_tests TEST_FILTER "Election.SeededSafety:History.SeededClients:History.SnapshotPower" PROPERTIES LABELS long)
# Keep POSIX open/write/sync/reopen behavior while avoiding hundreds of
# thousands of physical syncs on developer laptops during the hot workload.
gtest_discover_tests(raftkv_tests TEST_FILTER "History.HighContention"
    WORKING_DIRECTORY /tmp PROPERTIES LABELS long)
add_executable(raftkv server/main.cpp)
target_link_libraries(raftkv PRIVATE raftkv_core)
target_compile_definitions(raftkv_tests PRIVATE SCENARIOS="${CMAKE_CURRENT_SOURCE_DIR}/tests/scenarios.tsv")
find_package(Python3 REQUIRED COMPONENTS Interpreter)
add_test(NAME Process.Live COMMAND ${Python3_EXECUTABLE} -B
    ${CMAKE_CURRENT_SOURCE_DIR}/tests/live.py $<TARGET_FILE:raftkv>)
set_tests_properties(Process.Live PROPERTIES LABELS "fast;process" TIMEOUT 60)
add_executable(check_history tools/check_history.cpp tools/linearizable.cpp)
target_link_libraries(check_history PRIVATE raftkv_core)
add_test(NAME Process.Proxy COMMAND ${Python3_EXECUTABLE} -B
    ${CMAKE_CURRENT_SOURCE_DIR}/tests/proxy_test.py $<TARGET_FILE:raftkv> $<TARGET_FILE:check_history>)
set_tests_properties(Process.Proxy PROPERTIES LABELS "fast;process" TIMEOUT 45)
add_test(NAME Process.Latency COMMAND ${Python3_EXECUTABLE} -B
    ${CMAKE_CURRENT_SOURCE_DIR}/tests/latency.py $<TARGET_FILE:raftkv>)
set_tests_properties(Process.Latency PROPERTIES LABELS "long;process" TIMEOUT 40)

# Packaged redis-tools are normally on PATH. An extracted prefix also
# works on machines where installing system packages is undesirable.
set(RAFTKV_REDIS_PREFIX "" CACHE PATH "Local Redis tools prefix (bin and lib)")
if(RAFTKV_REDIS_PREFIX)
    set_property(TEST Process.Live PROPERTY ENVIRONMENT_MODIFICATION
        "PATH=path_list_prepend:${RAFTKV_REDIS_PREFIX}/bin"
        "LD_LIBRARY_PATH=path_list_prepend:${RAFTKV_REDIS_PREFIX}/lib/${CMAKE_LIBRARY_ARCHITECTURE}")
endif()
