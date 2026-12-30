#include "redis_proxy/config.h"

#include <cstdio>
#include <fstream>
#include <iostream>

#include "conn_util/endpoint.h"
#include "test_common.h"

int main() {
  redis_proxy::Endpoint ep;
  RP_REQUIRE(redis_proxy::Endpoint::parse("127.0.0.1:6380", &ep));
  RequireEqual(ep.host(), "127.0.0.1");
  RP_REQUIRE(ep.port() == 6380);
  RP_REQUIRE(!redis_proxy::Endpoint::parse("127.0.0.1", &ep));
  RP_REQUIRE(!redis_proxy::Endpoint::parse("127.0.0.1:0", &ep));
  RP_REQUIRE(!redis_proxy::Endpoint::parse("127.0.0.1:70000", &ep));

  const char* path = "config_test.conf";
  {
    std::ofstream out(path);
    out << "listen = 0.0.0.0:6379\n";
    out << "redis = 127.0.0.1:6380\n";
    out << "workers = 2\n";
    out << "backend_conns_per_worker = 3\n";
    out << "max_request_bytes = 4096\n";
    out << "max_bulk_bytes = 2048\n";
    out << "max_array_elements = 32\n";
    out << "max_pipeline_commands_per_read = 16\n";
    out << "max_client_output_bytes = 8192\n";
    out << "read_timeout_ms = 3600000\n";
  }

  const char* file_argv[] = {"redis_proxy", "--config", path};
  redis_proxy::Config cfg;
  RP_REQUIRE(redis_proxy::LoadConfigFromArgs(3, const_cast<char**>(file_argv), &cfg));
  RP_REQUIRE(cfg.listen.port() == 6379);
  RP_REQUIRE(cfg.redis.port() == 6380);
  RP_REQUIRE(cfg.workers == 2);
  RP_REQUIRE(cfg.backend_conns_per_worker == 3);
  RP_REQUIRE(cfg.max_request_bytes == 4096);
  RP_REQUIRE(cfg.max_bulk_bytes == 2048);
  RP_REQUIRE(cfg.max_array_elements == 32);
  RP_REQUIRE(cfg.max_pipeline_commands_per_read == 16);
  RP_REQUIRE(cfg.max_client_output_bytes == 8192);
  RP_REQUIRE(cfg.read_timeout_ms == 3600000);

  const char* argv[] = {"redis_proxy",     "--config", path,       "--workers",     "4",
                        "--backend-conns", "2",        "--listen", "127.0.0.1:6390"};
  redis_proxy::Config cli_cfg;
  RP_REQUIRE(redis_proxy::LoadConfigFromArgs(9, const_cast<char**>(argv), &cli_cfg));
  RP_REQUIRE(cli_cfg.workers == 4);
  RP_REQUIRE(cli_cfg.backend_conns_per_worker == 2);
  RP_REQUIRE(cli_cfg.listen.port() == 6390);

  auto check_bad_file = [](const std::string& content) {
    const char* bad_path = "config_test_bad.conf";
    {
      std::ofstream out(bad_path);
      out << content;
    }
    const char* bad_argv[] = {"redis_proxy", "--config", bad_path};
    redis_proxy::Config bad_cfg;
    const bool ok = redis_proxy::LoadConfigFromArgs(3, const_cast<char**>(bad_argv), &bad_cfg);
    std::remove(bad_path);
    RP_REQUIRE(!ok);
  };
  check_bad_file("max_request_bytes = \n");
  check_bad_file("max_request_bytes = -1\n");
  check_bad_file("max_request_bytes = 999999999999999999999999999999\n");
  check_bad_file("max_client_output_bytes = 0\n");
  check_bad_file("read_timeout_ms = \n");
  check_bad_file("read_timeout_ms = 0\n");
  check_bad_file("read_timeout_ms = 99999999999999\n");
  check_bad_file("write_timeout_ms = 0\n");
  check_bad_file("connect_timeout_ms = 0\n");
  check_bad_file("redis = invalid-host:6380\n");
  check_bad_file("redis = 0.0.0.0:6380\n");
  check_bad_file("redis = *:6380\n");
  check_bad_file("redis = 0:6380\n");
  check_bad_file("listen = invalid-host:6379\n");

  const char* bad_redis_argv[] = {"redis_proxy", "--redis", "badhost:6380"};
  redis_proxy::Config bad_cli;
  RP_REQUIRE(!redis_proxy::LoadConfigFromArgs(3, const_cast<char**>(bad_redis_argv), &bad_cli));

  // Bug 2 regression: --config followed by CLI overrides must validate only after
  // all left-to-right options are applied.
  const char* override_path = "config_test_override.conf";
  {
    std::ofstream out(override_path);
    out << "redis = 0.0.0.0:6380\n";
    out << "workers = 0\n";
  }
  {
    const char* override_argv[] = {
        "redis_proxy", "--config", override_path, "--redis", "127.0.0.1:6380", "--workers", "2"};
    redis_proxy::Config merged;
    RP_REQUIRE(redis_proxy::LoadConfigFromArgs(7, const_cast<char**>(override_argv), &merged));
    RequireEqual(merged.redis.host(), "127.0.0.1");
    RP_REQUIRE(merged.redis.port() == 6380);
    RP_REQUIRE(merged.workers == 2);
  }
  {
    const char* no_override_argv[] = {"redis_proxy", "--config", override_path};
    redis_proxy::Config merged;
    RP_REQUIRE(!redis_proxy::LoadConfigFromArgs(3, const_cast<char**>(no_override_argv), &merged));
  }
  std::remove(override_path);

  std::remove(path);
  std::cout << "config_test passed\n";
  return 0;
}
