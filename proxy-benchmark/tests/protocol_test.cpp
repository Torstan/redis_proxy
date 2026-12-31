#include <algorithm>
#include <cstddef>
#include <iostream>
#include <limits>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "reply_stream.h"
#include "test_common.h"
#include "workload.h"

namespace {

using namespace benchmark;
constexpr std::size_t kUnlimited = std::numeric_limits<std::size_t>::max();

bool ConsumeAll(RespReplyStream& stream, std::string_view bytes, int* count = nullptr,
                std::size_t max_replies = kUnlimited) {
  return stream.consume(bytes, max_replies, [count](bool) {
    if (count) ++(*count);
    return true;
  });
}

bool ParseCmdArgs(const std::vector<std::string>& extra, Options& opts, std::string& err) {
  std::vector<std::string> args = {"proxy-benchmark", "--server=127.0.0.1:6379", "--qps=1"};
  args.insert(args.end(), extra.begin(), extra.end());
  std::vector<char*> argv;
  argv.reserve(args.size());
  for (auto& s : args) argv.push_back(s.data());
  return parseOptions(static_cast<int>(argv.size()), argv.data(), opts, err);
}

void TestReplyStream() {
  const std::string bin = std::string("\x00\xff\r\n", 4) + std::string(1000, 'b');
  const std::string wire =
      "+OK\r\n-ERR denied\r\n:0\r\n:-9223372036854775808\r\n:9223372036854775807\r\n"
      "$-1\r\n$0\r\n\r\n$" +
      std::to_string(bin.size()) + "\r\n" + bin +
      "\r\n*-1\r\n*0\r\n*3\r\n-ERR nested\r\n$3\r\nabc\r\n*1\r\n:42\r\n-WRONGTYPE tail\r\n";
  // Top-level '-' marks error; nested '-' inside an array does not.
  const std::vector<bool> expected = {false, true,  false, false, false, false,
                                      false, false, false, false, false, true};

  for (std::size_t step : {wire.size(), std::size_t{1}, std::size_t{7}}) {
    RespReplyStream stream;
    std::vector<bool> got;
    for (std::size_t pos = 0; pos < wire.size(); pos += step) {
      const auto chunk = std::string_view(wire).substr(pos, std::min(step, wire.size() - pos));
      RP_REQUIRE(stream.consume(chunk, kUnlimited, [&got](bool is_error) {
        got.push_back(is_error);
        return true;
      }));
    }
    RP_REQUIRE(got == expected);
  }

  // 64 KiB header limit boundary and reset() recovery.
  {
    RespReplyStream stream;
    int count = 0;
    RP_REQUIRE(ConsumeAll(stream, "+" + std::string(64 * 1024 - 3, 'a') + "\r\n", &count));
    RP_REQUIRE(count == 1);
    RP_REQUIRE(!ConsumeAll(stream, "+" + std::string(64 * 1024 - 2, 'a') + "\r\n"));
    stream.reset();
    RP_REQUIRE(!ConsumeAll(stream, "+" + std::string(64 * 1024, 'a')));
    stream.reset();
    RP_REQUIRE(ConsumeAll(stream, "+PONG\r\n", &count));
    RP_REQUIRE(count == 2);
  }

  // Malformed RESP2 frames and split bad bulk trailer.
  for (std::string_view bad : {
           "?bad\r\n",
           "+\n",
           ":abc\r\n",
           ":9223372036854775808\r\n",
           "$-2\r\n",
           "*-2\r\n",
           "$2\r\nabX\n",
           "$2\r\nab\rX",
           "*9223372036854775807\r\n*9223372036854775807\r\n*9223372036854775807\r\n",
       }) {
    RespReplyStream stream;
    RP_REQUIRE(!ConsumeAll(stream, bad));
  }
  {
    RespReplyStream stream;
    RP_REQUIRE(ConsumeAll(stream, "$2\r\nab\r"));
    RP_REQUIRE(!ConsumeAll(stream, "X"));
  }

  // Unsolicited bytes (full or 1-byte), callback early stop, and empty string_view while buffered.
  {
    RespReplyStream stream;
    RP_REQUIRE(!ConsumeAll(stream, "+EXTRA\r\n", nullptr, 0));
    stream.reset();
    RP_REQUIRE(!ConsumeAll(stream, "+", nullptr, 0));
    stream.reset();

    int count = 0;
    RP_REQUIRE(!ConsumeAll(stream, "+OK\r\n+E", &count, 1));
    RP_REQUIRE(count == 1);
    stream.reset();

    int calls = 0;
    RP_REQUIRE(
        !stream.consume("+1\r\n+2\r\n+3\r\n", kUnlimited, [&calls](bool) { return ++calls < 2; }));
    RP_REQUIRE(calls == 2);
    stream.reset();

    RP_REQUIRE(ConsumeAll(stream, "+PO"));
    RP_REQUIRE(ConsumeAll(stream, std::string_view{}));
    RP_REQUIRE(!ConsumeAll(stream, std::string_view{}, nullptr, 0));
  }
}

void TestWorkload() {
  Options opts;
  std::string err;

  // Static template: zero-copy reuse, quoting, and non-placeholder double underscores.
  {
    RP_REQUIRE(ParseCmdArgs({"--cmd=SET \"__custom__\" 'a b'"}, opts, err));
    Workload w;
    RP_REQUIRE(w.compile(opts, err) && !w.hasPlaceholders());
    RequireEqual(w.staticFrame(), "*3\r\n$3\r\nSET\r\n$10\r\n__custom__\r\n$3\r\na b\r\n");
    std::string scratch;
    RP_REQUIRE(w.frame(12345, scratch).data() == w.staticFrame().data() && scratch.empty());
  }

  // Dynamic placeholders: deterministic per-seed frames (partial-write resume contract).
  {
    RP_REQUIRE(ParseCmdArgs({"--cmd=HSET k:__rand__int:100:50__ __rand_str:8__ __rand__int:10__",
                             "--rand_int_length=5"},
                            opts, err));
    Workload w;
    RP_REQUIRE(w.compile(opts, err) && w.hasPlaceholders());
    std::string s1;
    std::string s2;
    const std::string f1(w.frame(42, s1));
    RequireEqual(f1, w.frame(42, s2));
    const std::string prefix = "*4\r\n$4\r\nHSET\r\n$7\r\nk:";
    RP_REQUIRE(f1.rfind(prefix, 0) == 0);
    const int k = std::stoi(f1.substr(prefix.size(), 5));
    RP_REQUIRE(k >= 100 && k < 150);
    const std::size_t field_hdr = prefix.size() + 5;
    RP_REQUIRE(f1.compare(field_hdr, 6, "\r\n$8\r\n") == 0);
    constexpr std::string_view kAlpha =
        "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_-";
    for (char ch : std::string_view(f1).substr(field_hdr + 6, 8)) {
      RP_REQUIRE(kAlpha.find(ch) != std::string_view::npos);
    }
    const std::size_t val_hdr = field_hdr + 14;
    RP_REQUIRE(f1.compare(val_hdr, 6, "\r\n$5\r\n") == 0);
    const int v = std::stoi(f1.substr(val_hdr + 6, 5));
    RP_REQUIRE(v >= 0 && v < 10 && f1.compare(val_hdr + 11, 2, "\r\n") == 0);
  }

  // 1-byte binary ID collision swap covers all 256 distinct byte values.
  {
    RP_REQUIRE(ParseCmdArgs({"--cmd=GET __rand__int:256__", "--rand_int_length=1"}, opts, err));
    Workload w;
    RP_REQUIRE(w.compile(opts, err) && w.frameBytes() == 20);
    std::set<unsigned char> seen;
    std::string scratch;
    for (std::size_t seed = 0; seed < 8000 && seen.size() < 256; ++seed) {
      seen.insert(static_cast<unsigned char>(w.frame(seed, scratch)[17]));
    }
    RP_REQUIRE(seen.size() == 256);
  }

  // Compile-time range/size overflow rejections (incl. size_t overflow on start + count - 1).
  for (const std::vector<std::string>& bad : std::vector<std::vector<std::string>>{
           {"--cmd=SET k 'unterminated"},
           {"--cmd=GET __rand__int:300__", "--rand_int_length=1"},
           {"--cmd=GET __rand_int:18446744073709551615:2__"},
           {"--cmd=SET __rand_str:40000000__ __rand_str:40000000__"},
       }) {
    RP_REQUIRE(ParseCmdArgs(bad, opts, err));
    Workload w;
    RP_REQUIRE(!w.compile(opts, err) && !err.empty());
  }
}

}  // namespace

int main() {
  TestReplyStream();
  TestWorkload();
  std::cout << "benchmark_protocol_test passed\n";
  return 0;
}
