#pragma once

#include <cstddef>
#include <cstdint>
#include <limits>
#include <string_view>

#include "redis_proxy/buffer.h"

namespace redis_proxy {

enum class ParseStatus : std::uint8_t { kOk, kNeedMore, kError };

struct RespFrameView {
  std::size_t consumed = 0;
  std::string_view command_name;
  std::size_t argc = 0;
};

class RespParser {
 public:
  struct Limits {
    std::size_t max_bulk_bytes = 1024 * 1024;
    std::size_t max_array_elements = 1024;
    std::size_t max_depth = 8;
    std::size_t max_frame_bytes = std::numeric_limits<std::size_t>::max();
  };

  RespParser() = default;

  void setLimits(std::size_t max_bulk_bytes, std::size_t max_array_elements, std::size_t max_depth,
                 std::size_t max_frame_bytes = std::numeric_limits<std::size_t>::max());
  ParseStatus peekFrameView(IoBuffer& input, std::size_t offset, RespFrameView* out) const;
  ParseStatus nextReplyFrame(IoBuffer& input, BufferChain* out) const;

 private:
  Limits limits_;
};

}  // namespace redis_proxy
