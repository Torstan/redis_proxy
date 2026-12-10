#include "workload.h"

#include "redis/resp.h"

#include <algorithm>
#include <charconv>
#include <cstring>
#include <limits>
#include <ostream>
#include <random>
#include <stdexcept>
#include <utility>

namespace benchmark {
namespace {

bool fail(std::string& error, std::string message) {
  error = std::move(message);
  return false;
}

template <typename T>
bool number(std::string_view text, T& output, bool allow_zero = false) {
  T value{};
  const char* end = text.data() + text.size();
  auto result = std::from_chars(text.data(), end, value);
  if (result.ec != std::errc{} || result.ptr != end || value < 0 ||
      (value == 0 && !allow_zero)) return false;
  output = value;
  return true;
}

constexpr std::size_t kValueOffsets = 1U << 20;

void fillRandom(std::string& bytes, std::mt19937_64& rng) {
  for (std::size_t i = 0; i < bytes.size();) {
    const auto bits = rng();
    const auto n = std::min(sizeof(bits), bytes.size() - i);
    std::memcpy(bytes.data() + i, &bits, n);
    i += n;
  }
}

void writeBinaryId(char* key, std::size_t width, std::size_t id) {
  while (width) {
    key[--width] = static_cast<char>(id & 0xff);
    id >>= 8;
  }
}

}  // namespace

bool parseOptions(int argc, char** argv, Options& options, std::string& error) {
  Options o;
  bool command_given = false;
  for (int i = 1; i < argc; ++i) {
    const std::string arg = argv[i];
    if (arg == "--max-inflight")
      return fail(error, "--max-inflight was removed. Use --pipeline-len N for batches or omit it for one request per connection.");
    if (++i == argc) return fail(error, "missing value for " + arg);
    const std::string_view value = argv[i];
    bool ok = true;
    if (arg == "--server") {
      sockaddr_in address{};
      ok = conn_util::Endpoint::parse(std::string(value), &o.server) &&
           o.server.host() != "*" && o.server.host() != "0" && o.server.toSockAddr(&address);
    } else if (arg == "--command") {
      std::string name(value);
      for (char& c : name) if (c >= 'a' && c <= 'z') c -= 'a' - 'A';
      if (name == "PING") o.command = Command::Ping;
      else if (name == "GET") o.command = Command::Get;
      else if (name == "SET") o.command = Command::Set;
      else return fail(error, "--command expects PING, GET or SET");
      command_given = true;
    } else if (arg == "--qps") ok = number(value, o.qps);
    else if (arg == "--threads") ok = number(value, o.threads);
    else if (arg == "--clients") ok = number(value, o.clients);
    else if (arg == "--key-size") ok = number(value, o.key_size, true);
    else if (arg == "--value-size") ok = number(value, o.value_size, true);
    else if (arg == "--key-count") ok = number(value, o.key_count);
    else if (arg == "--pipeline-len") ok = number(value, o.pipeline_len);
    else if (arg == "--timeout-ms") ok = number(value, o.timeout_ms);
    else if (arg == "--seconds") ok = number(value, o.seconds);
    else return fail(error, "unknown option " + arg);
    if (!ok) return fail(error, "invalid value for " + arg);
  }
  if (!o.server.port() || !command_given || !o.qps)
    return fail(error, "--server, --command and --qps are required");
  if (o.threads > o.clients) return fail(error, "--threads exceeds --clients");
  if (o.clients > std::numeric_limits<std::size_t>::max() / o.pipeline_len ||
      o.qps > std::numeric_limits<std::uint64_t>::max() / static_cast<unsigned>(o.seconds))
    return fail(error, "requested workload exceeds the counter range");
  if (o.command != Command::Ping && o.key_size < sizeof(std::size_t) &&
      o.key_count > (std::size_t{1} << (8 * o.key_size)))
    return fail(error, "too many different keys for --key-size");
  options = std::move(o);
  return true;
}

void usage(std::ostream& out) {
  out << "usage: proxy-benchmark --server IPv4:port --command PING|GET|SET --qps N\n"
         "       [--threads 1] [--clients 50] [--key-size 16] [--value-size 3]\n"
         "       [--key-count 1] [--timeout-ms 1000] [--pipeline-len 1] [--seconds 30]\n"
         "All clients connect before measurement. An idle connection sends up to --pipeline-len commands\n"
         "and waits for every reply in the batch. The default is one request per connection at a time.\n"
         "SET writes each key once and keeps the data. Sending stops at --key-count or --seconds.\n"
         "GET samples a key ID uniformly with replacement for each request. A missing key is a successful reply.\n";
}

void Workload::encodeId(char* bytes, std::size_t id) const {
  char* end = bytes + options_.key_size;
  if (id < decimal_count_) {
    // The template already supplies the leading ASCII zeroes.
    while (id) {
      *--end = static_cast<char>('0' + id % 10);
      id /= 10;
    }
    return;
  }

  writeBinaryId(bytes, options_.key_size, id);
  // The decimal keys occupy some binary representations. Swap each such
  // representation with the vacant binary slot for that decimal number.
  std::size_t decimal_id;
  const auto parsed = std::from_chars(bytes, end, decimal_id);
  if (parsed.ec == std::errc{} && parsed.ptr == end)
    writeBinaryId(bytes, options_.key_size, decimal_id);
}

std::string_view Workload::value(std::size_t id) const {
  if (!options_.value_size) return {};
  const auto offset = (value_start_ + id * value_stride_) % kValueOffsets;
  return {value_pool_.data() + offset, options_.value_size};
}

std::size_t Workload::frameBytes() const {
  return head_.size() + (options_.command == Command::Set ? options_.value_size + 2 : 0);
}

Workload::Frame Workload::frame(std::size_t id, std::string& scratch) const {
  std::string_view head = head_;
  if (id) {
    if (scratch.size() != head_.size()) {
      scratch = head_;
    } else if (options_.key_size) {
      std::memset(scratch.data() + key_offset_, '0', options_.key_size);
    }
    encodeId(scratch.data() + key_offset_, id);
    head = scratch;
  }
  if (options_.command == Command::Set) return {head, value(id), "\r\n"};
  return {head, {}, {}};
}

Workload::Workload(const Options& options) : options_(options) {
  if (options.command == Command::Ping) {
    redis::PackCommand({"PING"}, &head_);
    return;
  }

  decimal_count_ = options.key_count;
  if (std::to_string(options.key_count - 1).size() > options.key_size) {
    decimal_count_ = 1;
    for (std::size_t i = 0; i < options.key_size; ++i) decimal_count_ *= 10;
  }
  const bool writing = options.command == Command::Set;
  redis::PackArrayHeader(writing ? 3 : 2, &head_);
  redis::PackBulkString(writing ? "SET" : "GET", &head_);
  redis::PackBulkString(std::string(options.key_size, '0'), &head_);
  key_offset_ = head_.size() - options.key_size - 2;
  if (!writing) return;

  head_ += "$" + std::to_string(options.value_size) + "\r\n";
  if (!options.value_size) return;
  if (options.value_size > value_pool_.max_size() - (kValueOffsets - 1))
    throw std::length_error("value exceeds buffer size limit");
  std::random_device random;
  std::seed_seq seed{random(), random(), random(), random()};
  std::mt19937_64 rng(seed);
  // Every offset exposes a contiguous full value, including multi-MiB SETs.
  value_pool_.resize(kValueOffsets - 1 + options.value_size);
  fillRandom(value_pool_, rng);
  value_start_ = rng() % kValueOffsets;
  value_stride_ = (rng() % kValueOffsets) | 1;
}

}  // namespace benchmark
