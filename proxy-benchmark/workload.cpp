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
constexpr char kPrintableAlphabet[65] =
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_-";

void fillRandom(std::string& bytes, std::mt19937_64& rng) {
  for (std::size_t i = 0; i < bytes.size();) {
    const auto bits = rng();
    const auto n = std::min(sizeof(bits), bytes.size() - i);
    std::memcpy(bytes.data() + i, &bits, n);
    i += n;
  }
}

void fillPrintableRandom(std::string& bytes, std::mt19937_64& rng) {
  for (std::size_t i = 0; i < bytes.size();) {
    auto bits = rng();
    for (int j = 0; j < 10 && i < bytes.size(); ++j, ++i) {
      bytes[i] = kPrintableAlphabet[bits & 63];
      bits >>= 6;
    }
  }
}

std::uint64_t splitMix64(std::uint64_t& state) {
  state += 0x9e3779b97f4a7c15ULL;
  std::uint64_t z = state;
  z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
  z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
  return z ^ (z >> 31);
}

void writeBinaryId(char* key, std::size_t width, std::size_t id) {
  while (width) {
    key[--width] = static_cast<char>(id & 0xff);
    id >>= 8;
  }
}

std::size_t computeDecimalCount(std::size_t max_value, std::size_t width) {
  if (std::to_string(max_value).size() <= width) {
    return std::numeric_limits<std::size_t>::max();
  }
  std::size_t limit = 1;
  for (std::size_t i = 0; i < width; ++i) limit *= 10;
  return limit;
}

void encodeIdInto(char* bytes, std::size_t width, std::size_t decimal_count, std::size_t id) {
  char* end = bytes + width;
  if (id < decimal_count) {
    // Caller fills bytes with leading ASCII zeroes.
    while (id) {
      *--end = static_cast<char>('0' + id % 10);
      id /= 10;
    }
    return;
  }
  writeBinaryId(bytes, width, id);
  // The decimal keys occupy some binary representations. Swap each such
  // representation with the vacant binary slot for that decimal number.
  std::size_t decimal_id;
  const auto parsed = std::from_chars(bytes, end, decimal_id);
  if (parsed.ec == std::errc{} && parsed.ptr == end)
    writeBinaryId(bytes, width, decimal_id);
}

bool tokenizeCommand(std::string_view input, std::vector<std::string>& tokens, std::string& error) {
  tokens.clear();
  std::size_t i = 0;
  while (i < input.size()) {
    while (i < input.size() && (input[i] == ' ' || input[i] == '\t' || input[i] == '\r' || input[i] == '\n'))
      ++i;
    if (i >= input.size()) break;
    std::string token;
    while (i < input.size() && input[i] != ' ' && input[i] != '\t' && input[i] != '\r' && input[i] != '\n') {
      if (input[i] == '\'' || input[i] == '"') {
        const char quote = input[i++];
        while (i < input.size() && input[i] != quote) {
          if (quote == '"' && input[i] == '\\' && i + 1 < input.size()) ++i;
          token.push_back(input[i++]);
        }
        if (i >= input.size()) return fail(error, "unterminated quote in --cmd");
        ++i;
      } else {
        token.push_back(input[i++]);
      }
    }
    tokens.push_back(std::move(token));
  }
  if (tokens.empty()) return fail(error, "--cmd must contain at least one argument");
  return true;
}

bool parsePlaceholderSpec(std::string_view spec, const Options& o,
                          CustomPlaceholder& out, std::string& error) {
  auto parseRandIntArgs = [&](std::string_view rest) -> bool {
    out.kind = CustomPlaceholder::Kind::RandInt;
    out.length = o.rand_int_length;
    out.start = 0;
    out.count = o.rand_int_count;
    if (!rest.empty()) {
      if (rest.front() != ':') return false;
      rest.remove_prefix(1);
      const auto colon = rest.find(':');
      if (colon == std::string_view::npos) {
        if (!number(rest, out.count)) return false;
      } else {
        if (!number(rest.substr(0, colon), out.start, true) ||
            !number(rest.substr(colon + 1), out.count)) {
          return false;
        }
      }
    }
    if (out.start > std::numeric_limits<std::size_t>::max() - (out.count - 1)) {
      error = "rand_int range overflows size_t";
      return false;
    }
    const std::size_t max_val = out.start + (out.count - 1);
    if (out.length < sizeof(std::size_t) && max_val >= (std::size_t{1} << (8 * out.length))) {
      error = "rand_int range exceeds --rand_int_length capacity";
      return false;
    }
    out.decimal_count = computeDecimalCount(max_val, out.length);
    return true;
  };

  auto parseRandStrArgs = [&](std::string_view rest) -> bool {
    out.kind = CustomPlaceholder::Kind::RandStr;
    out.length = o.rand_str_length;
    if (!rest.empty()) {
      if (rest.front() != ':') return false;
      rest.remove_prefix(1);
      if (!number(rest, out.length, true)) return false;
    }
    return true;
  };

  for (std::string_view prefix : {"rand__int", "rand_int"}) {
    if (spec == prefix || (spec.size() > prefix.size() && spec.substr(0, prefix.size()) == prefix &&
                           spec[prefix.size()] == ':')) {
      return parseRandIntArgs(spec.substr(prefix.size()));
    }
  }
  for (std::string_view prefix : {"rand_str", "rand__str"}) {
    if (spec == prefix || (spec.size() > prefix.size() && spec.substr(0, prefix.size()) == prefix &&
                           spec[prefix.size()] == ':')) {
      return parseRandStrArgs(spec.substr(prefix.size()));
    }
  }
  return false;
}

bool buildCustomTemplate(const Options& o, std::string& head,
                         std::vector<CustomPlaceholder>& placeholders,
                         std::size_t& max_str_len, std::string& error) {
  std::vector<std::string> tokens;
  if (!tokenizeCommand(o.cmd_template, tokens, error)) return false;

  head.clear();
  placeholders.clear();
  max_str_len = 0;
  redis::PackArrayHeader(tokens.size(), &head);

  for (const std::string& tok : tokens) {
    std::string expanded;
    std::vector<CustomPlaceholder> local;
    std::size_t pos = 0;
    while (pos < tok.size()) {
      const std::size_t open = tok.find("__", pos);
      if (open == std::string::npos) {
        expanded.append(tok.data() + pos, tok.size() - pos);
        break;
      }
      const std::size_t close = tok.find("__", open + 2);
      if (close == std::string::npos) {
        expanded.append(tok.data() + pos, tok.size() - pos);
        break;
      }
      // Handle __rand__int...__ where an internal "__" appears between "rand" and "int".
      std::size_t end_marker = close;
      const std::string_view candidate(tok.data() + open + 2, close - (open + 2));
      if (candidate == "rand") {
        const std::size_t next_close = tok.find("__", close + 2);
        if (next_close != std::string::npos) end_marker = next_close;
      }
      const std::string_view spec(tok.data() + open + 2, end_marker - (open + 2));
      CustomPlaceholder ph;
      std::string spec_error;
      if (parsePlaceholderSpec(spec, o, ph, spec_error)) {
        expanded.append(tok.data() + pos, open - pos);
        ph.offset = expanded.size();
        expanded.append(ph.length, ph.kind == CustomPlaceholder::Kind::RandInt ? '0' : 'a');
        if (ph.kind == CustomPlaceholder::Kind::RandStr) {
          max_str_len = std::max(max_str_len, ph.length);
        }
        local.push_back(ph);
        pos = end_marker + 2;
      } else if (!spec_error.empty()) {
        return fail(error, std::move(spec_error));
      } else if (spec.rfind("rand__int", 0) == 0 || spec.rfind("rand_int", 0) == 0 ||
                 spec.rfind("rand_str", 0) == 0 || spec.rfind("rand__str", 0) == 0) {
        return fail(error, "invalid placeholder __" + std::string(spec) + "__ in --cmd");
      } else {
        expanded.append(tok.data() + pos, open + 2 - pos);
        pos = open + 2;
      }
    }
    head += "$" + std::to_string(expanded.size()) + "\r\n";
    const std::size_t payload_start = head.size();
    head += expanded;
    head += "\r\n";
    for (auto& ph : local) {
      ph.offset += payload_start;
      placeholders.push_back(ph);
    }
  }
  return true;
}

}  // namespace

bool parseOptions(int argc, char** argv, Options& options, std::string& error) {
  Options o;
  bool command_given = false;
  bool cmd_given = false;
  for (int i = 1; i < argc; ++i) {
    std::string arg = argv[i];
    std::string_view value;
    bool has_inline_value = false;
    const auto eq = arg.find('=');
    if (eq != std::string::npos) {
      value = std::string_view(argv[i] + eq + 1);
      arg.resize(eq);
      has_inline_value = true;
    }
    if (arg == "--max-inflight")
      return fail(error, "--max-inflight was removed. Use --pipeline-len N for batches or omit it for one request per connection.");
    if (!has_inline_value) {
      if (++i == argc) return fail(error, "missing value for " + arg);
      value = argv[i];
    }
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
    } else if (arg == "--cmd") {
      o.cmd_template = std::string(value);
      o.command = Command::Custom;
      cmd_given = true;
    } else if (arg == "--qps") ok = number(value, o.qps);
    else if (arg == "--threads") ok = number(value, o.threads);
    else if (arg == "--clients") ok = number(value, o.clients);
    else if (arg == "--key-size") ok = number(value, o.key_size, true);
    else if (arg == "--value-size") ok = number(value, o.value_size, true);
    else if (arg == "--key-count") ok = number(value, o.key_count);
    else if (arg == "--rand_int_count" || arg == "--rand-int-count") ok = number(value, o.rand_int_count);
    else if (arg == "--rand_int_length" || arg == "--rand-int-length") ok = number(value, o.rand_int_length);
    else if (arg == "--rand_str_length" || arg == "--rand-str-length") ok = number(value, o.rand_str_length, true);
    else if (arg == "--pipeline-len") ok = number(value, o.pipeline_len);
    else if (arg == "--timeout-ms") ok = number(value, o.timeout_ms);
    else if (arg == "--seconds") ok = number(value, o.seconds);
    else return fail(error, "unknown option " + arg);
    if (!ok) return fail(error, "invalid value for " + arg);
  }
  if (command_given && cmd_given)
    return fail(error, "--command and --cmd are mutually exclusive");
  if (!o.server.port() || (!command_given && !cmd_given) || !o.qps)
    return fail(error, "--server, --command (or --cmd) and --qps are required");
  if (o.threads > o.clients) return fail(error, "--threads exceeds --clients");
  if (o.clients > std::numeric_limits<std::size_t>::max() / o.pipeline_len ||
      o.qps > std::numeric_limits<std::uint64_t>::max() / static_cast<unsigned>(o.seconds))
    return fail(error, "requested workload exceeds the counter range");
  if (cmd_given) {
    std::string head;
    std::vector<CustomPlaceholder> placeholders;
    std::size_t max_str_len = 0;
    if (!buildCustomTemplate(o, head, placeholders, max_str_len, error)) return false;
  } else if (o.command != Command::Ping && o.key_size < sizeof(std::size_t) &&
             o.key_count > (std::size_t{1} << (8 * o.key_size))) {
    return fail(error, "too many different keys for --key-size");
  }
  options = std::move(o);
  return true;
}

void usage(std::ostream& out) {
  out << "usage: proxy-benchmark --server IPv4:port (--command PING|GET|SET | --cmd TEMPLATE) --qps N\n"
         "       [--threads 1] [--clients 50] [--key-size 16] [--value-size 3]\n"
         "       [--key-count 1] [--rand_int_count 10000] [--rand_int_length 16]\n"
         "       [--rand_str_length 16] [--timeout-ms 1000] [--pipeline-len 1] [--seconds 30]\n"
         "All clients connect before measurement. An idle connection sends up to --pipeline-len commands\n"
         "and waits for every reply in the batch. The default is one request per connection at a time.\n"
         "SET writes each key once and keeps the data. Sending stops at --key-count or --seconds.\n"
         "GET samples a key ID uniformly with replacement for each request. A missing key is a successful reply.\n"
         "--cmd expands __rand__int__ (or __rand__int:COUNT__ / __rand__int:START:COUNT__) and\n"
         "__rand_str__ (or __rand_str:LEN__) independently on every occurrence per request.\n";
}

void Workload::encodeId(char* bytes, std::size_t id) const {
  encodeIdInto(bytes, options_.key_size, decimal_count_, id);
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
  if (options_.command == Command::Custom) {
    if (scratch.size() != head_.size()) scratch = head_;
    std::uint64_t state = static_cast<std::uint64_t>(id);
    for (const auto& p : placeholders_) {
      const std::uint64_t r = splitMix64(state);
      char* dst = scratch.data() + p.offset;
      if (p.kind == CustomPlaceholder::Kind::RandInt) {
        const std::size_t val = p.start + static_cast<std::size_t>(r % p.count);
        std::memset(dst, '0', p.length);
        encodeIdInto(dst, p.length, p.decimal_count, val);
      } else if (p.length > 0) {
        const std::size_t offset = static_cast<std::size_t>(r & (kValueOffsets - 1));
        std::memcpy(dst, value_pool_.data() + offset, p.length);
      }
    }
    return {scratch, {}, {}};
  }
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
  if (options.command == Command::Custom) {
    std::size_t max_str_len = 0;
    std::string error;
    if (!buildCustomTemplate(options, head_, placeholders_, max_str_len, error)) {
      throw std::invalid_argument(error);
    }
    if (max_str_len > 0) {
      if (max_str_len > value_pool_.max_size() - (kValueOffsets - 1))
        throw std::length_error("rand_str exceeds buffer size limit");
      std::random_device random;
      std::seed_seq seed{random(), random(), random(), random()};
      std::mt19937_64 rng(seed);
      value_pool_.resize(kValueOffsets - 1 + max_str_len);
      fillPrintableRandom(value_pool_, rng);
    }
    return;
  }

  decimal_count_ = computeDecimalCount(options.key_count - 1, options.key_size);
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
