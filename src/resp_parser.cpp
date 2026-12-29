#include "redis_proxy/resp_parser.h"

#include <algorithm>
#include <cstring>
#include <limits>

namespace redis_proxy {
namespace {

constexpr std::size_t kMaxParserDepth = 128;

const char* FindLf(const char* begin, const char* end) noexcept {
  const std::size_t rem = static_cast<std::size_t>(end - begin);
  const std::size_t fast = rem < 32 ? rem : 32;
  for (std::size_t i = 0; i < fast; ++i) {
    if (begin[i] == '\n') return begin + i;
  }
  if (rem <= fast) return nullptr;
  return static_cast<const char*>(std::memchr(begin + fast, '\n', rem - fast));
}

bool ParseUnsigned(const char* begin, const char* end, std::size_t* out) noexcept {
  if (begin >= end) return false;
  std::size_t value = 0;
  constexpr std::size_t kLimit = std::numeric_limits<std::size_t>::max();
  for (const char* p = begin; p < end; ++p) {
    const unsigned char d = static_cast<unsigned char>(*p - '0');
    if (d > 9U) return false;
    if (value > (kLimit - d) / 10) return false;
    value = value * 10 + d;
  }
  *out = value;
  return true;
}

bool ParseSignedInt64(const char* begin, const char* end, std::int64_t* out) noexcept {
  if (begin >= end) return false;
  const bool negative = (*begin == '-');
  if (negative) {
    ++begin;
    if (begin >= end) return false;
  }
  std::uint64_t mag = 0;
  const std::uint64_t limit =
      negative ? (std::uint64_t{1} << 63U)
               : static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max());
  for (const char* p = begin; p < end; ++p) {
    const unsigned char d = static_cast<unsigned char>(*p - '0');
    if (d > 9U) return false;
    if (mag > (limit - d) / 10) return false;
    mag = mag * 10 + d;
  }
  if (negative) {
    *out = mag == (std::uint64_t{1} << 63U) ? std::numeric_limits<std::int64_t>::min()
                                            : -static_cast<std::int64_t>(mag);
  } else {
    *out = static_cast<std::int64_t>(mag);
  }
  return true;
}

ParseStatus ScanCommandFrame(std::string_view input, const RespParser::Limits& limits,
                             RespFrameView* out) noexcept {
  if (input.empty()) return ParseStatus::kNeedMore;
  if (limits.max_frame_bytes == 0) return ParseStatus::kError;
  const bool capped = input.size() >= limits.max_frame_bytes;
  if (input.size() > limits.max_frame_bytes) {
    input.remove_suffix(input.size() - limits.max_frame_bytes);
  }
  if (input[0] != '*' || limits.max_depth < 1) return ParseStatus::kError;

  const char* data = input.data();
  const char* end = data + input.size();
  const char* lf = FindLf(data + 1, end);
  if (!lf) return capped ? ParseStatus::kError : ParseStatus::kNeedMore;
  if (lf == data + 1 || lf[-1] != '\r') return ParseStatus::kError;

  std::size_t argc = 0;
  if (!ParseUnsigned(data + 1, lf - 1, &argc) || argc == 0 ||
      argc > static_cast<std::size_t>(std::numeric_limits<std::int64_t>::max()) ||
      argc > limits.max_array_elements) {
    return ParseStatus::kError;
  }

  const char* p = lf + 1;
  std::string_view command_name;
  for (std::size_t i = 0; i < argc; ++i) {
    if (p >= end) return capped ? ParseStatus::kError : ParseStatus::kNeedMore;
    if (*p != '$') return ParseStatus::kError;
    const char* blf = FindLf(p + 1, end);
    if (!blf) return capped ? ParseStatus::kError : ParseStatus::kNeedMore;
    if (blf == p + 1 || blf[-1] != '\r') return ParseStatus::kError;

    std::size_t bulk_len = 0;
    if (!ParseUnsigned(p + 1, blf - 1, &bulk_len) ||
        bulk_len > static_cast<std::size_t>(std::numeric_limits<std::int64_t>::max()) ||
        bulk_len > limits.max_bulk_bytes) {
      return ParseStatus::kError;
    }
    const char* body = blf + 1;
    const std::size_t avail = static_cast<std::size_t>(end - body);
    if (bulk_len > avail || avail - bulk_len < 2) {
      return capped ? ParseStatus::kError : ParseStatus::kNeedMore;
    }
    if (body[bulk_len] != '\r' || body[bulk_len + 1] != '\n') {
      return ParseStatus::kError;
    }
    if (i == 0) {
      command_name = std::string_view(body, bulk_len);
    }
    p = body + bulk_len + 2;
  }

  out->consumed = static_cast<std::size_t>(p - data);
  out->command_name = command_name;
  out->argc = argc;
  return ParseStatus::kOk;
}

ParseStatus ScanReplyFrame(std::string_view input, const RespParser::Limits& limits,
                           std::size_t* consumed) noexcept {
  if (input.empty()) return ParseStatus::kNeedMore;
  if (limits.max_frame_bytes == 0) return ParseStatus::kError;
  const bool capped = input.size() >= limits.max_frame_bytes;
  if (input.size() > limits.max_frame_bytes) {
    input.remove_suffix(input.size() - limits.max_frame_bytes);
  }

  const std::size_t max_depth = std::min(limits.max_depth, kMaxParserDepth);
  // Intentionally uninitialized; only stack[0..depth) is ever read.
  std::size_t stack[kMaxParserDepth];
  std::size_t depth = 0;
  const char* const data = input.data();
  const char* const end = data + input.size();
  const char* p = data;

  for (;;) {
    if (p >= end) return capped ? ParseStatus::kError : ParseStatus::kNeedMore;
    const char prefix = *p;
    if (prefix != '+' && prefix != '-' && prefix != ':' && prefix != '$' && prefix != '*') {
      return ParseStatus::kError;
    }
    if (prefix == '*' && depth >= max_depth) {
      return ParseStatus::kError;
    }

    const char* lf = FindLf(p + 1, end);
    if (!lf) return capped ? ParseStatus::kError : ParseStatus::kNeedMore;
    if (lf == p + 1 || lf[-1] != '\r') return ParseStatus::kError;

    if (prefix == '+' || prefix == '-') {
      p = lf + 1;
    } else {
      std::int64_t number = 0;
      if (!ParseSignedInt64(p + 1, lf - 1, &number)) {
        return ParseStatus::kError;
      }
      p = lf + 1;
      if (prefix == '$') {
        if (number < -1) return ParseStatus::kError;
        if (number >= 0) {
          if (static_cast<std::uint64_t>(number) > limits.max_bulk_bytes) {
            return ParseStatus::kError;
          }
          const std::size_t bulk_len = static_cast<std::size_t>(number);
          const std::size_t avail = static_cast<std::size_t>(end - p);
          if (bulk_len > avail || avail - bulk_len < 2) {
            return capped ? ParseStatus::kError : ParseStatus::kNeedMore;
          }
          if (p[bulk_len] != '\r' || p[bulk_len + 1] != '\n') {
            return ParseStatus::kError;
          }
          p += bulk_len + 2;
        }
      } else if (prefix == '*') {
        if (number < -1) return ParseStatus::kError;
        if (number > 0) {
          if (static_cast<std::uint64_t>(number) > limits.max_array_elements) {
            return ParseStatus::kError;
          }
          stack[depth++] = static_cast<std::size_t>(number);
          continue;
        }
      }
    }

    while (depth > 0) {
      if (--stack[depth - 1] > 0) break;
      --depth;
    }
    if (depth == 0) {
      *consumed = static_cast<std::size_t>(p - data);
      return ParseStatus::kOk;
    }
  }
}

}  // namespace

void RespParser::setLimits(std::size_t max_bulk_bytes, std::size_t max_array_elements,
                           std::size_t max_depth, std::size_t max_frame_bytes) {
  limits_.max_bulk_bytes = max_bulk_bytes;
  limits_.max_array_elements = max_array_elements;
  limits_.max_depth = max_depth;
  limits_.max_frame_bytes = max_frame_bytes;
}

ParseStatus RespParser::peekFrameView(IoBuffer& input, std::size_t offset,
                                      RespFrameView* out) const {
  if (offset > input.readableBytes()) return ParseStatus::kError;
  if (offset == input.readableBytes()) return ParseStatus::kNeedMore;
  return ScanCommandFrame(input.readableView().substr(offset), limits_, out);
}

ParseStatus RespParser::nextReplyFrame(IoBuffer& input, BufferChain* out) const {
  if (input.readableBytes() == 0) return ParseStatus::kNeedMore;
  std::size_t consumed = 0;
  const ParseStatus status = ScanReplyFrame(input.readableView(), limits_, &consumed);
  if (status != ParseStatus::kOk) return status;
  *out = input.slicePrefix(consumed);
  return ParseStatus::kOk;
}

}  // namespace redis_proxy
