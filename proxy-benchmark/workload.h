#pragma once

#include "conn_util/endpoint.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <string>
#include <string_view>
#include <vector>

namespace benchmark {

enum class Command { Ping, Get, Set, Custom };

struct CustomPlaceholder {
  enum class Kind { RandInt, RandStr };
  Kind kind = Kind::RandInt;
  std::size_t offset = 0;
  std::size_t length = 0;
  std::size_t start = 0;
  std::size_t count = 1;
  std::size_t decimal_count = 0;
};

struct Options {
  conn_util::Endpoint server;
  Command command = Command::Ping;
  std::string cmd_template;
  std::uint64_t qps = 0;
  std::size_t threads = 1;
  std::size_t clients = 50;
  std::size_t key_size = 16;
  std::size_t value_size = 3;
  std::size_t key_count = 1;
  std::size_t rand_int_count = 10000;
  std::size_t rand_int_length = 16;
  std::size_t rand_str_length = 16;
  std::size_t pipeline_len = 1;
  int timeout_ms = 1000;
  int seconds = 30;
};

bool parseOptions(int argc, char** argv, Options& options, std::string& error);
void usage(std::ostream& out);

class Workload {
public:
  using Frame = std::array<std::string_view, 3>;
  explicit Workload(const Options& options);

  std::size_t frameBytes() const;
  // Views remain valid until scratch is reused. The value is shared by all workers.
  Frame frame(std::size_t id, std::string& scratch) const;

private:
  void encodeId(char* key, std::size_t id) const;
  std::string_view value(std::size_t id) const;
  Options options_;
  std::string head_, value_pool_;
  std::vector<CustomPlaceholder> placeholders_;
  std::size_t key_offset_ = 0;
  std::size_t decimal_count_ = 0;
  std::size_t value_start_ = 0, value_stride_ = 1;
};

}  // namespace benchmark
