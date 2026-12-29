add_executable(proxy-benchmark main.cpp worker.cpp connection.cpp workload.cpp metrics.cpp)
target_link_libraries(proxy-benchmark PRIVATE cpp_util_conn_util redis_resp pthread
                                              redis_proxy_warnings)
if(REDIS_PROXY_USE_JEMALLOC)
  target_link_libraries(proxy-benchmark PRIVATE redis_proxy_jemalloc)
endif()
set_target_properties(proxy-benchmark PROPERTIES RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}")

if(REDIS_PROXY_BUILD_TESTS)
  add_executable(benchmark_metrics_test tests/metrics_test.cpp metrics.cpp)
  target_link_libraries(benchmark_metrics_test PRIVATE pthread redis_proxy_warnings)
  target_include_directories(benchmark_metrics_test PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR} ${PROJECT_SOURCE_DIR}/tests)
  add_test(NAME benchmark_metrics_test COMMAND benchmark_metrics_test)

  find_package(Python3 COMPONENTS Interpreter QUIET)
  if(Python3_Interpreter_FOUND)
    add_test(NAME benchmark_cli_test COMMAND ${Python3_EXECUTABLE}
      ${CMAKE_CURRENT_SOURCE_DIR}/tests/benchmark_cli_test.py $<TARGET_FILE:proxy-benchmark>)
  else()
    message(STATUS "Python 3 unavailable: skipping benchmark CLI integration tests")
  endif()
endif()
