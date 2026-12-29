#include "workload.h"

#include <algorithm>
#include <charconv>
#include <cstring>
#include <limits>
#include <ostream>
#include <random>
#include <utility>

#include "redis/resp.h"

namespace benchmark {
namespace {

bool fail(std::string& error, std::string message) {
  error = std::move(message);
  return false;
}

template <typename T>
bool number(std::string_view text, T& output, bool allow_zero = false) {
  T value{};
  const char* begin = text.data();
  const char* end = begin + text.size();
  auto result = std::from_chars(begin, end, value);
  if (result.ec != std::errc{} || result.ptr != end || value < 0 || (value == 0 && !allow_zero))
    return false;
  output = value;
  return true;
}

constexpr std::size_t kValueOffsets = std::size_t{1} << 20U;
constexpr std::size_t kMaxFrameBytes = std::size_t{64} * 1024 * 1024;
constexpr char kPrintableAlphabet[65] =
    "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_-";

void fillPrintableRandom(std::string& bytes, std::mt19937_64& rng) {
  for (std::size_t i = 0; i < bytes.size();) {
    auto bits = rng();
    for (int j = 0; j < 10 && i < bytes.size(); ++j, ++i) {
      bytes[i] = kPrintableAlphabet[bits & 63U];
      bits >>= 6U;
    }
  }
}

std::uint64_t splitMix64(std::uint64_t& state) {
  state += 0x9e3779b97f4a7c15ULL;
  std::uint64_t z = state;
  z = (z ^ (z >> 30U)) * 0xbf58476d1ce4e5b9ULL;
  z = (z ^ (z >> 27U)) * 0x94d049bb133111ebULL;
  return z ^ (z >> 31U);
}

void writeBinaryId(char* key, std::size_t width, std::size_t id) {
  while (width) {
    key[--width] = static_cast<char>(id & 0xffU);
    id >>= 8U;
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
  if (parsed.ec == std::errc{} && parsed.ptr == end) writeBinaryId(bytes, width, decimal_id);
}

bool tokenizeCommand(std::string_view input, std::vector<std::string>& tokens, std::string& error) {
  tokens.clear();
  std::size_t i = 0;
  while (i < input.size()) {
    while (i < input.size() &&
           (input[i] == ' ' || input[i] == '\t' || input[i] == '\r' || input[i] == '\n'))
      ++i;
    if (i >= input.size()) break;
    std::string token;
    while (i < input.size() && input[i] != ' ' && input[i] != '\t' && input[i] != '\r' &&
           input[i] != '\n') {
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

bool parsePlaceholderSpec(std::string_view spec, const Options& o, CustomPlaceholder& out,
                          std::string& error) {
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
    if (out.length > kMaxFrameBytes) {
      error = "rand_int length exceeds maximum frame size";
      return false;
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
    if (out.length > kMaxFrameBytes) {
      error = "rand_str length exceeds maximum frame size";
      return false;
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
                         std::vector<CustomPlaceholder>& placeholders, std::size_t& max_str_len,
                         std::string& error) {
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
    auto hasRoom = [&](std::size_t n) { return n <= kMaxFrameBytes - expanded.size(); };
    while (pos < tok.size()) {
      const std::size_t open = tok.find("__", pos);
      const std::size_t close =
          open == std::string::npos ? std::string::npos : tok.find("__", open + 2);
      if (close == std::string::npos) {
        if (!hasRoom(tok.size() - pos))
          return fail(error, "compiled --cmd frame exceeds maximum size");
        expanded.append(tok.data() + pos, tok.size() - pos);
        break;
      }
      // Handle __rand__int...__ / __rand__str...__ where an internal "__" appears after "rand".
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
        const std::size_t literal_len = open - pos;
        if (!hasRoom(literal_len) || ph.length > kMaxFrameBytes - expanded.size() - literal_len) {
          return fail(error, "compiled --cmd frame exceeds maximum size");
        }
        expanded.append(tok.data() + pos, literal_len);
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
        const std::size_t literal_len = open + 2 - pos;
        if (!hasRoom(literal_len)) return fail(error, "compiled --cmd frame exceeds maximum size");
        expanded.append(tok.data() + pos, literal_len);
        pos = open + 2;
      }
    }
    const std::string bulk_header = "$" + std::to_string(expanded.size()) + "\r\n";
    if (bulk_header.size() + 2 > kMaxFrameBytes - head.size() ||
        expanded.size() > kMaxFrameBytes - head.size() - bulk_header.size() - 2) {
      return fail(error, "compiled --cmd frame exceeds maximum size");
    }
    head += bulk_header;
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
      return fail(error,
                  "--max-inflight was removed. Use --pipeline-len N for batches or omit it for one "
                  "request per connection.");
    if (arg == "--command")
      return fail(error,
                  "--command was removed. Use --cmd TEMPLATE instead (e.g. --cmd 'PING', --cmd "
                  "'GET __rand__int__', --cmd 'HGETALL __rand__int__').");
    if (arg == "--no-coalesce") {
      if (has_inline_value) return fail(error, "--no-coalesce does not take a value");
      o.coalesce = false;
      continue;
    }
    if (!has_inline_value) {
      if (++i == argc) return fail(error, "missing value for " + arg);
      value = argv[i];
    }
    bool ok = true;
    if (arg == "--server") {
      sockaddr_in address{};
      ok = conn_util::Endpoint::parse(std::string(value), &o.server) && o.server.host() != "*" &&
           o.server.host() != "0" && o.server.host() != "0.0.0.0" && o.server.toSockAddr(&address);
    } else if (arg == "--cmd") {
      o.cmd_template = std::string(value);
      cmd_given = true;
    } else if (arg == "--qps")
      ok = number(value, o.qps);
    else if (arg == "--threads")
      ok = number(value, o.threads);
    else if (arg == "--clients")
      ok = number(value, o.clients);
    else if (arg == "--rand_int_count" || arg == "--rand-int-count")
      ok = number(value, o.rand_int_count);
    else if (arg == "--rand_int_length" || arg == "--rand-int-length")
      ok = number(value, o.rand_int_length);
    else if (arg == "--rand_str_length" || arg == "--rand-str-length")
      ok = number(value, o.rand_str_length, true);
    else if (arg == "--pipeline-len")
      ok = number(value, o.pipeline_len);
    else if (arg == "--timeout-ms")
      ok = number(value, o.timeout_ms);
    else if (arg == "--seconds")
      ok = number(value, o.seconds);
    else if (arg == "--busy-poll-us")
      ok = number(value, o.busy_poll_us, true);
    else
      return fail(error, "unknown option " + arg);
    if (!ok) return fail(error, "invalid value for " + arg);
  }
  if (!o.server.port() || !cmd_given || !o.qps)
    return fail(error, "--server, --cmd and --qps are required");
  if (o.threads > o.clients) return fail(error, "--threads exceeds --clients");
  if (o.clients > std::numeric_limits<std::size_t>::max() / o.pipeline_len ||
      o.qps > std::numeric_limits<std::uint64_t>::max() / static_cast<unsigned>(o.seconds))
    return fail(error, "requested workload exceeds the counter range");
  options = std::move(o);
  return true;
}

void usage(std::ostream& out) {
  out << "usage: proxy-benchmark --server IPv4:port --cmd TEMPLATE --qps N\n"
         "       [--threads 1] [--clients 50] [--rand_int_count 10000] [--rand_int_length 16]\n"
         "       [--rand_str_length 16] [--timeout-ms 1000] [--pipeline-len 1] [--seconds 30]\n"
         "       [--no-coalesce] [--busy-poll-us 0]\n"
         "All clients connect before measurement. An idle connection sends up to --pipeline-len "
         "commands\n"
         "and waits for every reply in the batch. The default is one request per connection at a "
         "time.\n"
         "--cmd accepts any RESP2 command (e.g. 'PING', 'GET __rand__int__', 'SET __rand__int__ "
         "__rand_str__',\n"
         "'HGETALL __rand__int__', 'HMSET __rand__int__ __rand_str__ __rand__int__ "
         "__rand_str__').\n"
         "Each __rand__int__ (or __rand__int:COUNT__ / __rand__int:START:COUNT__) and "
         "__rand_str__\n"
         "(or __rand_str:LEN__) is replaced independently per request. Any non-error RESP2 reply "
         "succeeds.\n"
         "--no-coalesce disables macOS adaptive nanosleep coalescing; --busy-poll-us N busy-polls\n"
         "for N microseconds after activity across platforms.\n";
}

std::string_view Workload::frame(std::size_t seed, std::string& scratch) const {
  if (placeholders_.empty()) return head_;
  if (scratch.size() != head_.size()) scratch = head_;
  std::uint64_t state = static_cast<std::uint64_t>(seed);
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
  return scratch;
}

bool Workload::compile(const Options& options, std::string& error) {
  std::size_t max_str_len = 0;
  if (!buildCustomTemplate(options, head_, placeholders_, max_str_len, error)) {
    return false;
  }
  value_pool_.clear();
  if (max_str_len > 0) {
    if (max_str_len > value_pool_.max_size() - (kValueOffsets - 1)) {
      return fail(error, "rand_str exceeds buffer size limit");
    }
    std::random_device random;
    std::seed_seq seed{random(), random(), random(), random()};
    std::mt19937_64 rng(seed);
    value_pool_.resize(kValueOffsets - 1 + max_str_len);
    fillPrintableRandom(value_pool_, rng);
  }
  return true;
}

}  // namespace benchmark
