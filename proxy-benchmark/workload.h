#pragma once

#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <string>
#include <string_view>
#include <vector>

#include "conn_util/endpoint.h"

namespace benchmark {

struct Options {
  conn_util::Endpoint server;
  std::string cmd_template;
  std::uint64_t qps = 0;
  std::size_t threads = 1;
  std::size_t clients = 50;
  std::size_t rand_int_count = 10000;
  std::size_t rand_int_length = 16;
  std::size_t rand_str_length = 16;
  std::size_t pipeline_len = 1;
  int timeout_ms = 1000;
  int seconds = 30;
  bool coalesce = true;
  int busy_poll_us = 0;
};

bool parseOptions(int argc, char** argv, Options& options, std::string& error);
void usage(std::ostream& out);

class Workload {
 public:
  Workload() = default;
  bool compile(const Options& options, std::string& error);

  std::size_t frameBytes() const { return head_.size(); }
  bool hasPlaceholders() const { return !placeholders_.empty(); }
  std::string_view staticFrame() const { return head_; }
  // Returned view remains valid until scratch is reused (or forever when static).
  std::string_view frame(std::size_t seed, std::string& scratch) const;

 private:
  struct Placeholder {
    enum class Kind : std::uint8_t { RandInt, RandStr };
    Kind kind = Kind::RandInt;
    std::size_t offset = 0;
    std::size_t length = 0;
    std::size_t start = 0;
    std::size_t count = 1;
    std::size_t decimal_count = 0;
  };

  static bool parsePlaceholderSpec(std::string_view spec, const Options& options, Placeholder& out,
                                   std::string& error);
  bool buildCustomTemplate(const Options& options, std::size_t& max_str_len, std::string& error);

  std::string head_;
  std::string value_pool_;
  std::vector<Placeholder> placeholders_;
};

}  // namespace benchmark
