#include "redis_proxy/config.h"

#include <netinet/in.h>

#include <charconv>
#include <fstream>
#include <string>
#include <utility>

namespace redis_proxy {
namespace {

std::string Trim(const std::string& s) {
  const std::size_t first = s.find_first_not_of(" \t\r\n");
  if (first == std::string::npos) {
    return "";
  }
  const std::size_t last = s.find_last_not_of(" \t\r\n");
  return s.substr(first, last - first + 1);
}

bool ParseSize(const std::string& value, std::size_t* out) {
  if (value.empty()) {
    return false;
  }
  std::size_t parsed = 0;
  const char* begin = value.data();
  const char* end = begin + value.size();
  const auto res = std::from_chars(begin, end, parsed);
  if (res.ec != std::errc{} || res.ptr != end) {
    return false;
  }
  *out = parsed;
  return true;
}

bool ParseInt(const std::string& value, int* out) {
  if (value.empty()) {
    return false;
  }
  int parsed = 0;
  const char* begin = value.data();
  const char* end = begin + value.size();
  const auto res = std::from_chars(begin, end, parsed);
  if (res.ec != std::errc{} || res.ptr != end || parsed < 0 || parsed > 1000000) {
    return false;
  }
  *out = parsed;
  return true;
}

bool Apply(Config* cfg, const std::string& key, const std::string& value) {
  if (key == "listen") return Endpoint::parse(value, &cfg->listen);
  if (key == "redis") return Endpoint::parse(value, &cfg->redis);
  if (key == "workers") return ParseInt(value, &cfg->workers);
  if (key == "backend_conns_per_worker") {
    return ParseInt(value, &cfg->backend_conns_per_worker);
  }
  if (key == "max_request_bytes") {
    return ParseSize(value, &cfg->max_request_bytes);
  }
  if (key == "max_bulk_bytes") return ParseSize(value, &cfg->max_bulk_bytes);
  if (key == "max_array_elements") {
    return ParseSize(value, &cfg->max_array_elements);
  }
  if (key == "max_pipeline_commands_per_read") {
    return ParseSize(value, &cfg->max_pipeline_commands_per_read);
  }
  if (key == "max_client_output_bytes") {
    return ParseSize(value, &cfg->max_client_output_bytes);
  }
  if (key == "connect_timeout_ms") {
    return ParseInt(value, &cfg->connect_timeout_ms);
  }
  if (key == "read_timeout_ms") return ParseInt(value, &cfg->read_timeout_ms);
  if (key == "write_timeout_ms") return ParseInt(value, &cfg->write_timeout_ms);
  return false;
}

bool ParseConfigFile(const std::string& path, Config* out) {
  std::ifstream in(path);
  if (!in) {
    return false;
  }
  std::string line;
  while (std::getline(in, line)) {
    std::string trimmed = Trim(line);
    if (trimmed.empty() || trimmed[0] == '#') {
      continue;
    }
    const std::size_t eq = trimmed.find('=');
    if (eq == std::string::npos) {
      return false;
    }
    if (!Apply(out, Trim(trimmed.substr(0, eq)), Trim(trimmed.substr(eq + 1)))) {
      return false;
    }
  }
  return true;
}

}  // namespace

bool LoadConfigFile(const std::string& path, Config* out) {
  if (!ParseConfigFile(path, out)) {
    return false;
  }
  std::string error;
  return ValidateConfig(*out, &error);
}

bool LoadConfigFromArgs(int argc, char** argv, Config* out) {
  Config cfg;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    auto need_value = [&](std::string* value) -> bool {
      if (i + 1 >= argc) {
        return false;
      }
      *value = argv[++i];
      return true;
    };
    std::string value;
    if (arg == "--config") {
      if (!need_value(&value) || !ParseConfigFile(value, &cfg)) return false;
    } else if (arg == "--listen") {
      if (!need_value(&value) || !Endpoint::parse(value, &cfg.listen)) {
        return false;
      }
    } else if (arg == "--redis") {
      if (!need_value(&value) || !Endpoint::parse(value, &cfg.redis)) {
        return false;
      }
    } else if (arg == "--workers") {
      if (!need_value(&value) || !ParseInt(value, &cfg.workers)) return false;
    } else if (arg == "--backend-conns") {
      if (!need_value(&value) || !ParseInt(value, &cfg.backend_conns_per_worker)) {
        return false;
      }
    } else {
      return false;
    }
  }
  std::string error;
  if (!ValidateConfig(cfg, &error)) {
    return false;
  }
  *out = std::move(cfg);
  return true;
}

bool ValidateConfig(const Config& config, std::string* error) {
  sockaddr_in addr{};
  if (config.listen.port() == 0 || !config.listen.toSockAddr(&addr)) {
    if (error) *error = "invalid listen endpoint";
    return false;
  }
  if (config.redis.port() == 0 || config.redis.host() == "*" || config.redis.host() == "0" ||
      config.redis.host() == "0.0.0.0" || !config.redis.toSockAddr(&addr)) {
    if (error) *error = "invalid redis endpoint";
    return false;
  }
  if (config.workers <= 0) {
    if (error) *error = "workers must be positive";
    return false;
  }
  if (config.backend_conns_per_worker <= 0 || config.backend_conns_per_worker > 4) {
    if (error) *error = "backend_conns_per_worker must be 1..4";
    return false;
  }
  if (config.max_request_bytes == 0 || config.max_bulk_bytes == 0 ||
      config.max_array_elements == 0 || config.max_pipeline_commands_per_read == 0 ||
      config.max_client_output_bytes == 0) {
    if (error) *error = "limits must be positive";
    return false;
  }
  if (config.connect_timeout_ms <= 0 || config.read_timeout_ms <= 0 ||
      config.write_timeout_ms <= 0) {
    if (error) *error = "timeouts must be positive";
    return false;
  }
  return true;
}

}  // namespace redis_proxy
