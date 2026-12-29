#include "redis_proxy/resp_parser.h"

#include <algorithm>
#include <iostream>
#include <string>

#include "redis_proxy/buffer.h"
#include "test_common.h"

int main() {
  redis_proxy::BlockPool pool(64);
  redis_proxy::IoBuffer input(&pool);
  input.append("*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n");

  redis_proxy::RespParser parser;
  redis_proxy::RespFrameView frame;
  redis_proxy::ParseStatus status = parser.peekFrameView(input, 0, &frame);
  RP_REQUIRE(status == redis_proxy::ParseStatus::kOk);
  RP_REQUIRE(frame.consumed == 22);
  RP_REQUIRE(frame.argc == 2);
  RequireEqual(frame.command_name, "GET");
  RP_REQUIRE(input.slicePrefix(frame.consumed).toStringForTest() ==
             "*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n");

  input.append("*1\r\n$4\r\nPING");
  status = parser.peekFrameView(input, 0, &frame);
  RP_REQUIRE(status == redis_proxy::ParseStatus::kNeedMore);

  input.append("\r\n");
  status = parser.peekFrameView(input, 0, &frame);
  RP_REQUIRE(status == redis_proxy::ParseStatus::kOk);
  RequireEqual(frame.command_name, "PING");
  input.consume(frame.consumed);

  input.append("PING\r\n");
  status = parser.peekFrameView(input, 0, &frame);
  RP_REQUIRE(status == redis_proxy::ParseStatus::kError);

  redis_proxy::IoBuffer batch_input(&pool);
  const std::string ping = "*1\r\n$4\r\nPING\r\n";
  const std::string get = "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
  batch_input.append(ping + get);

  redis_proxy::RespFrameView first;
  status = parser.peekFrameView(batch_input, 0, &first);
  RP_REQUIRE(status == redis_proxy::ParseStatus::kOk);
  RP_REQUIRE(first.consumed == ping.size());
  RequireEqual(first.command_name, "PING");
  RP_REQUIRE(first.argc == 1);

  redis_proxy::RespFrameView second;
  status = parser.peekFrameView(batch_input, first.consumed, &second);
  RP_REQUIRE(status == redis_proxy::ParseStatus::kOk);
  RP_REQUIRE(second.consumed == get.size());
  RequireEqual(second.command_name, "GET");
  RP_REQUIRE(second.argc == 2);
  RP_REQUIRE(batch_input.readableBytes() == ping.size() + get.size());

  redis_proxy::BlockPool small_pool(16);
  redis_proxy::IoBuffer split_input(&small_pool);
  const std::string set_cmd = "*3\r\n$3\r\nSET\r\n$5\r\nsplit\r\n$5\r\nvalue\r\n";
  split_input.append(set_cmd + ping);
  redis_proxy::RespFrameView split_first;
  status = parser.peekFrameView(split_input, 0, &split_first);
  RP_REQUIRE(status == redis_proxy::ParseStatus::kOk);
  RP_REQUIRE(split_first.consumed == set_cmd.size());
  RequireEqual(split_first.command_name, "SET");
  RP_REQUIRE(split_first.argc == 3);
  RP_REQUIRE(split_input.readableBytes() == set_cmd.size() + ping.size());

  redis_proxy::IoBuffer invalid_batch(&pool);
  invalid_batch.append(ping + "PING\r\n");
  redis_proxy::RespFrameView valid_prefix;
  status = parser.peekFrameView(invalid_batch, 0, &valid_prefix);
  RP_REQUIRE(status == redis_proxy::ParseStatus::kOk);
  redis_proxy::RespFrameView invalid_second;
  status = parser.peekFrameView(invalid_batch, valid_prefix.consumed, &invalid_second);
  RP_REQUIRE(status == redis_proxy::ParseStatus::kError);
  RP_REQUIRE(invalid_batch.readableBytes() == ping.size() + 6);

  parser.setLimits(2 * 1024 * 1024, 10000, 8);
  redis_proxy::IoBuffer large_input(&pool);
  std::string large_request = "*4097\r\n$4\r\nMGET\r\n";
  for (int i = 0; i < 4096; ++i) large_request += "$1\r\nk\r\n";
  large_input.append(large_request);
  redis_proxy::RespFrameView large_info;
  RP_REQUIRE(parser.peekFrameView(large_input, 0, &large_info) == redis_proxy::ParseStatus::kOk);
  RP_REQUIRE(large_info.argc == 4097);
  RP_REQUIRE(large_info.consumed == large_request.size());

  redis_proxy::IoBuffer nested(&pool);
  std::string nested_reply = "*2\r\n*1500\r\n";
  for (int i = 0; i < 1500; ++i) nested_reply += ":1\r\n";
  nested_reply += "*1500\r\n";
  for (int i = 0; i < 1500; ++i) nested_reply += "$1\r\nx\r\n";
  nested.append(nested_reply);
  redis_proxy::BufferChain reply;
  RP_REQUIRE(parser.nextReplyFrame(nested, &reply) == redis_proxy::ParseStatus::kOk);
  RequireEqual(reply.toStringForTest(), nested_reply);

  redis_proxy::RespParser fragmented_parser;
  fragmented_parser.setLimits(2 * 1024 * 1024, 1000000, 8);
  redis_proxy::IoBuffer fragmented(&pool);
  fragmented.append("*1000000\r\n");
  const auto fragmented_status = fragmented_parser.peekFrameView(fragmented, 0, &large_info);
  RP_REQUIRE(fragmented_status == redis_proxy::ParseStatus::kNeedMore);

  // A byte limit applies to each frame, not to the whole buffered pipeline.
  parser.setLimits(1024, 100, 8, ping.size());
  redis_proxy::IoBuffer limited(&pool);
  limited.append(ping + ping);
  RP_REQUIRE(parser.peekFrameView(limited, 0, &first) == redis_proxy::ParseStatus::kOk);
  RP_REQUIRE(parser.peekFrameView(limited, first.consumed, &second) ==
             redis_proxy::ParseStatus::kOk);
  limited.clear();
  limited.append(get);
  RP_REQUIRE(parser.peekFrameView(limited, 0, &first) == redis_proxy::ParseStatus::kError);

  parser.setLimits(1024, 100, 2);
  limited.clear();
  limited.append("*1\r\n*1\r\n*0\r\n");
  RP_REQUIRE(parser.nextReplyFrame(limited, &reply) == redis_proxy::ParseStatus::kError);

  // Large command and reply arrays must parse cleanly and release temporary state.
  {
    redis_proxy::RespParser shrinking_parser;
    shrinking_parser.setLimits(2 * 1024 * 1024, 20000, 8);
    redis_proxy::BlockPool big_pool(4096);
    redis_proxy::IoBuffer big_array(&big_pool);
    std::string req = "*10001\r\n$4\r\nMGET\r\n";
    for (int i = 0; i < 10000; ++i) req += "$1\r\nk\r\n";
    big_array.append(req);
    redis_proxy::RespFrameView info;
    const auto st = shrinking_parser.peekFrameView(big_array, 0, &info);
    RP_REQUIRE(st == redis_proxy::ParseStatus::kOk);
    RP_REQUIRE(info.argc == 10001);

    // Draining a large multi-block IoBuffer must release linearized_ capacity.
    big_array.consume(info.consumed);
    RP_REQUIRE(big_array.readableBytes() == 0);

    // Large array reply exercises O(1)-memory iterative array reply scanning.
    std::string big_reply = "*6000\r\n";
    for (int i = 0; i < 6000; ++i) big_reply += "$1\r\nv\r\n";
    big_array.append(big_reply);
    redis_proxy::BufferChain big_reply_out;
    RP_REQUIRE(shrinking_parser.nextReplyFrame(big_array, &big_reply_out) ==
               redis_proxy::ParseStatus::kOk);
    RP_REQUIRE(big_reply_out.size() == big_reply.size());
    RP_REQUIRE(big_array.readableBytes() == 0);

    // Incremental multi-block bulk frame must parse cleanly across chunks.
    redis_proxy::IoBuffer streamed(&big_pool);
    std::string bulk_cmd =
        "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$262144\r\n" + std::string(262144, 'v') + "\r\n";
    for (std::size_t pos = 0; pos < bulk_cmd.size(); pos += 1024) {
      const std::size_t n = std::min<std::size_t>(1024, bulk_cmd.size() - pos);
      streamed.append(std::string_view(bulk_cmd).substr(pos, n));
      const auto s = shrinking_parser.peekFrameView(streamed, 0, &info);
      if (pos + n < bulk_cmd.size()) {
        RP_REQUIRE(s == redis_proxy::ParseStatus::kNeedMore);
      } else {
        RP_REQUIRE(s == redis_proxy::ParseStatus::kOk);
        RP_REQUIRE(info.consumed == bulk_cmd.size());
      }
    }
  }

  // Unified reply scanner and peekFrameView edge cases match RESP2 limits.
  {
    redis_proxy::RespParser fast_parser;
    fast_parser.setLimits(8, 4, 2, 32);
    redis_proxy::IoBuffer buf(&pool);
    redis_proxy::BufferChain out;

    buf.append(
        "+OK\r\n+\r\n-ERR x\r\n:42\r\n:9223372036854775807\r\n:-9223372036854775808\r\n"
        "$-1\r\n$0\r\n\r\n$3\r\nabc\r\n*-1\r\n*0\r\n*2\r\n*1\r\n:1\r\n*0\r\n");
    for (const char* expected :
         {"+OK\r\n", "+\r\n", "-ERR x\r\n", ":42\r\n", ":9223372036854775807\r\n",
          ":-9223372036854775808\r\n", "$-1\r\n", "$0\r\n\r\n", "$3\r\nabc\r\n", "*-1\r\n",
          "*0\r\n", "*2\r\n*1\r\n:1\r\n*0\r\n"}) {
      RP_REQUIRE(fast_parser.nextReplyFrame(buf, &out) == redis_proxy::ParseStatus::kOk);
      RequireEqual(out.toStringForTest(), expected);
    }
    RP_REQUIRE(fast_parser.nextReplyFrame(buf, &out) == redis_proxy::ParseStatus::kNeedMore);

    // Invalid replies: oversized bulk, bad trailer, bad integer, overflow, negative length,
    // excess array elements, depth overflow, and oversized frame.
    for (const char* bad_reply :
         {"$9\r\n123456789\r\n", "$2\r\nabXX", ":12a\r\n", ":+1\r\n", ":9223372036854775808\r\n",
          ":-9223372036854775809\r\n", "$-2\r\n", "*-2\r\n", "*5\r\n:1\r\n:2\r\n:3\r\n:4\r\n:5\r\n",
          "*1\r\n*1\r\n*-1\r\n", "+01234567890123456789012345678901\r\n"}) {
      buf.append(bad_reply);
      RP_REQUIRE(fast_parser.nextReplyFrame(buf, &out) == redis_proxy::ParseStatus::kError);
      buf.clear();
    }

    // max_depth == 0 rejects arrays (including *0 / *-1) while still accepting scalar replies.
    fast_parser.setLimits(8, 4, 0, 32);
    buf.append("+OK\r\n");
    RP_REQUIRE(fast_parser.nextReplyFrame(buf, &out) == redis_proxy::ParseStatus::kOk);
    RequireEqual(out.toStringForTest(), "+OK\r\n");
    for (const char* depth0_bad : {"*0\r\n", "*-1\r\n", "*1\r\n:1\r\n"}) {
      buf.append(depth0_bad);
      RP_REQUIRE(fast_parser.nextReplyFrame(buf, &out) == redis_proxy::ParseStatus::kError);
      buf.clear();
    }
    fast_parser.setLimits(8, 4, 2, 16);

    // Invalid command frames (non-bulk element, empty array, null bulk, exceeding limits).
    redis_proxy::RespFrameView view;
    for (const char* bad_cmd : {"*2\r\n$3\r\nGET\r\n:1\r\n", "*0\r\n", "*-1\r\n", "*1\r\n$-1\r\n",
                                "*5\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n$1\r\ne\r\n"}) {
      buf.append(bad_cmd);
      RP_REQUIRE(fast_parser.peekFrameView(buf, 0, &view) == redis_proxy::ParseStatus::kError);
      buf.clear();
    }
  }

  std::cout << "resp_parser_test passed\n";
  return 0;
}
