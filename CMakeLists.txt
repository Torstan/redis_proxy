cmake_minimum_required(VERSION 3.16)
project(redis_proxy LANGUAGES C CXX ASM)

set(CMAKE_POLICY_VERSION_MINIMUM 3.5)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(REDIS_PROXY_USE_JEMALLOC "Link redis_proxy with bundled jemalloc" ON)
option(REDIS_PROXY_BUILD_TESTS "Build redis_proxy tests" ON)
option(REDIS_PROXY_BUILD_BENCH "Build redis_proxy benchmarks" ON)
option(REDIS_PROXY_WERROR "Treat compiler warnings as errors on project targets" ON)
set(REDIS_PROXY_SANITIZER "none" CACHE STRING
  "Sanitizer mode: none, asan, ubsan, asan_ubsan, tsan")
set_property(CACHE REDIS_PROXY_SANITIZER PROPERTY STRINGS
  none asan ubsan asan_ubsan tsan)

if(NOT REDIS_PROXY_SANITIZER STREQUAL "none")
  if(REDIS_PROXY_USE_JEMALLOC)
    message(FATAL_ERROR
      "REDIS_PROXY_USE_JEMALLOC=ON cannot be combined with REDIS_PROXY_SANITIZER=${REDIS_PROXY_SANITIZER}. "
      "Configure with -DREDIS_PROXY_USE_JEMALLOC=OFF.")
  endif()
  if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    message(FATAL_ERROR
      "REDIS_PROXY_SANITIZER=${REDIS_PROXY_SANITIZER} requires Clang or GCC.")
  endif()
  if(REDIS_PROXY_SANITIZER STREQUAL "asan")
    set(REDIS_PROXY_SANITIZER_FLAGS -fsanitize=address -fno-omit-frame-pointer)
  elseif(REDIS_PROXY_SANITIZER STREQUAL "ubsan")
    set(REDIS_PROXY_SANITIZER_FLAGS -fsanitize=undefined -fno-sanitize-recover=all -fno-omit-frame-pointer)
  elseif(REDIS_PROXY_SANITIZER STREQUAL "asan_ubsan")
    set(REDIS_PROXY_SANITIZER_FLAGS -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer)
  elseif(REDIS_PROXY_SANITIZER STREQUAL "tsan")
    set(REDIS_PROXY_SANITIZER_FLAGS -fsanitize=thread -fno-omit-frame-pointer)
  else()
    message(FATAL_ERROR
      "Unsupported REDIS_PROXY_SANITIZER='${REDIS_PROXY_SANITIZER}'. "
      "Expected one of: none, asan, ubsan, asan_ubsan, tsan.")
  endif()
  foreach(san_flag IN LISTS REDIS_PROXY_SANITIZER_FLAGS)
    add_compile_options($<$<COMPILE_LANGUAGE:C,CXX>:${san_flag}>)
  endforeach()
  add_link_options(${REDIS_PROXY_SANITIZER_FLAGS})
endif()

add_library(redis_proxy_warnings INTERFACE)
if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
  target_compile_options(redis_proxy_warnings INTERFACE
    -Wall
    -Wextra
    -Wpedantic
    -Wshadow
    -Wnon-virtual-dtor
    -Woverloaded-virtual
    -Wformat=2
    -Wimplicit-fallthrough
    -Wnull-dereference
    -Wundef
  )
  if(REDIS_PROXY_WERROR)
    target_compile_options(redis_proxy_warnings INTERFACE -Werror)
  endif()
endif()

if(REDIS_PROXY_USE_JEMALLOC)
  include(cmake/Jemalloc.cmake)
endif()

add_subdirectory(thirdparty/libco EXCLUDE_FROM_ALL)

set(CPP_UTIL_CONN_UTIL_DIR ${CMAKE_CURRENT_SOURCE_DIR}/thirdparty/cpp_util/conn_util)
add_library(cpp_util_conn_util STATIC
  ${CPP_UTIL_CONN_UTIL_DIR}/src/endpoint.cpp
  ${CPP_UTIL_CONN_UTIL_DIR}/src/fd_notifier.cpp
  ${CPP_UTIL_CONN_UTIL_DIR}/src/socket_utils.cpp)
target_include_directories(cpp_util_conn_util SYSTEM PUBLIC
  ${CPP_UTIL_CONN_UTIL_DIR}/include)
target_compile_features(cpp_util_conn_util PUBLIC cxx_std_17)

if(REDIS_PROXY_BUILD_TESTS)
  set(REDIS_PROXY_LIBCO_TEST_TARGETS
    test_co_routine
    test_co_async
    test_co_poll
    test_public_api
    test_runtime_boundaries
    test_io_backend
    test_connect)
  foreach(libco_test ${REDIS_PROXY_LIBCO_TEST_TARGETS})
    if(TARGET ${libco_test})
      list(APPEND REDIS_PROXY_PRESENT_LIBCO_TEST_TARGETS ${libco_test})
    endif()
  endforeach()
  if(REDIS_PROXY_PRESENT_LIBCO_TEST_TARGETS)
    add_custom_target(redis_proxy_libco_tests ALL
      DEPENDS ${REDIS_PROXY_PRESENT_LIBCO_TEST_TARGETS})
  endif()
endif()

add_library(redis_resp INTERFACE)
target_include_directories(redis_resp SYSTEM INTERFACE
  ${CMAKE_CURRENT_SOURCE_DIR}/thirdparty/cpp_util/redis/include)

file(GLOB REDIS_PROXY_CORE_SRCS CONFIGURE_DEPENDS src/*.cpp)
list(FILTER REDIS_PROXY_CORE_SRCS EXCLUDE REGEX ".*/main\\.cpp$")
add_library(redis_proxy_core ${REDIS_PROXY_CORE_SRCS})
target_include_directories(redis_proxy_core PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_include_directories(redis_proxy_core SYSTEM PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/thirdparty/libco)
target_link_libraries(redis_proxy_core PUBLIC cpp_util_conn_util colib_static redis_resp pthread)
target_link_libraries(redis_proxy_core PRIVATE redis_proxy_warnings)
if(NOT APPLE)
  target_link_libraries(redis_proxy_core PUBLIC dl)
endif()
if(REDIS_PROXY_USE_JEMALLOC)
  target_link_libraries(redis_proxy_core PUBLIC redis_proxy_jemalloc)
endif()

if(EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/src/main.cpp)
  add_executable(redis_proxy src/main.cpp)
  target_link_libraries(redis_proxy PRIVATE redis_proxy_core redis_proxy_warnings)
endif()

enable_testing()

if(REDIS_PROXY_BUILD_TESTS)
  file(GLOB REDIS_PROXY_TEST_SRCS CONFIGURE_DEPENDS tests/*_test.cpp)
  foreach(test_src ${REDIS_PROXY_TEST_SRCS})
    get_filename_component(test_name ${test_src} NAME_WE)
    add_executable(${test_name} ${test_src})
    target_link_libraries(${test_name} PRIVATE redis_proxy_core redis_proxy_warnings)
    add_test(NAME ${test_name} COMMAND ${test_name})
  endforeach()

  find_program(BASH_EXECUTABLE bash)
  if(NOT BASH_EXECUTABLE)
    message(FATAL_ERROR "bash is required to run shell tests")
  endif()

  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/lint_self_test.sh")
    add_test(NAME lint_self_test
             COMMAND "${BASH_EXECUTABLE}"
                     "${CMAKE_CURRENT_SOURCE_DIR}/tests/lint_self_test.sh")
  endif()

  if(TARGET redis_proxy AND EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/tests/redis/run_local_unit_tests.sh")
    add_test(NAME redis_unit_tests
             COMMAND "${BASH_EXECUTABLE}"
                     "${CMAKE_CURRENT_SOURCE_DIR}/tests/redis/run_local_unit_tests.sh"
                     "$<TARGET_FILE:redis_proxy>")
  endif()
endif()

if(REDIS_PROXY_BUILD_BENCH AND EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/bench/proxy_bench.cpp)
  add_executable(proxy_bench bench/proxy_bench.cpp)
  target_link_libraries(proxy_bench PRIVATE redis_proxy_core redis_proxy_warnings)
endif()

if(REDIS_PROXY_BUILD_BENCH)
  add_subdirectory(proxy-benchmark benchmark-build)
endif()
