#include "redis_proxy/resp_parser.h"

#include <algorithm>
#include <cstring>
#include <new>
#include <utility>

namespace redis_proxy {
namespace {

enum class FastStatus { kOk, kNeedMore, kError, kFallback };

const char* FindLf(const char* begin, const char* end) noexcept {
  return static_cast<const char*>(
      std::memchr(begin, '\n', static_cast<std::size_t>(end - begin)));
}

bool ParseUnsigned(const char* begin, const char* end,
                   std::size_t* out) noexcept {
  if (begin >= end) return false;
  std::size_t value = 0;
  constexpr std::size_t kLimit = std::numeric_limits<std::size_t>::max();
  for (const char* p = begin; p < end; ++p) {
    if (*p < '0' || *p > '9') return false;
    const std::size_t digit = static_cast<std::size_t>(*p - '0');
    if (value > (kLimit - digit) / 10) return false;
    value = value * 10 + digit;
  }
  *out = value;
  return true;
}

FastStatus FastPeekCommand(std::string_view input,
                           const redis::RespLimits& limits,
                           std::size_t max_frame_bytes,
                           RespFrameView* out) noexcept {
  if (input.empty()) return FastStatus::kNeedMore;
  if (max_frame_bytes == 0) return FastStatus::kError;
  const bool capped = input.size() >= max_frame_bytes;
  if (input.size() > max_frame_bytes) input = input.substr(0, max_frame_bytes);
  if (input[0] != '*' || limits.max_depth < 1) return FastStatus::kFallback;

  const char* data = input.data();
  const char* end = data + input.size();
  const char* lf = FindLf(data + 1, end);
  if (!lf) return capped ? FastStatus::kError : FastStatus::kNeedMore;
  if (lf == data + 1 || lf[-1] != '\r') return FastStatus::kError;

  std::size_t argc = 0;
  if (!ParseUnsigned(data + 1, lf - 1, &argc) || argc == 0 || argc > 64 ||
      argc > limits.max_array_elements) {
    return FastStatus::kFallback;
  }

  const char* p = lf + 1;
  std::string_view command_name;
  for (std::size_t i = 0; i < argc; ++i) {
    if (p >= end) return capped ? FastStatus::kError : FastStatus::kNeedMore;
    if (*p != '$') return FastStatus::kFallback;
    const char* blf = FindLf(p + 1, end);
    if (!blf) return capped ? FastStatus::kError : FastStatus::kNeedMore;
    if (blf == p + 1 || blf[-1] != '\r') return FastStatus::kError;

    std::size_t bulk_len = 0;
    if (!ParseUnsigned(p + 1, blf - 1, &bulk_len) ||
        bulk_len > static_cast<std::size_t>(std::numeric_limits<std::int64_t>::max()) ||
        bulk_len > limits.max_bulk_bytes) {
      return FastStatus::kFallback;
    }
    const char* body = blf + 1;
    const std::size_t avail = static_cast<std::size_t>(end - body);
    if (bulk_len > avail || avail - bulk_len < 2) {
      return capped ? FastStatus::kError : FastStatus::kNeedMore;
    }
    if (body[bulk_len] != '\r' || body[bulk_len + 1] != '\n') {
      return FastStatus::kError;
    }
    if (i == 0) {
      command_name = std::string_view(body, bulk_len);
    }
    p = body + bulk_len + 2;
  }

  out->consumed = static_cast<std::size_t>(p - data);
  out->command_name = command_name;
  out->argc = argc;
  return FastStatus::kOk;
}

FastStatus FastScanScalarReply(std::string_view input,
                               const redis::RespLimits& limits,
                               std::size_t max_frame_bytes,
                               std::size_t* consumed) noexcept {
  if (input.empty()) return FastStatus::kNeedMore;
  if (max_frame_bytes == 0) return FastStatus::kError;
  const bool capped = input.size() >= max_frame_bytes;
  if (input.size() > max_frame_bytes) input = input.substr(0, max_frame_bytes);

  const char prefix = input[0];
  if (prefix != '+' && prefix != '-' && prefix != ':' && prefix != '$') {
    return FastStatus::kFallback;
  }

  const char* data = input.data();
  const char* end = data + input.size();
  const char* lf = FindLf(data + 1, end);
  if (!lf) return capped ? FastStatus::kError : FastStatus::kNeedMore;
  if (lf == data + 1 || lf[-1] != '\r') return FastStatus::kError;

  if (prefix == '+' || prefix == '-') {
    *consumed = static_cast<std::size_t>((lf + 1) - data);
    return FastStatus::kOk;
  }

  const std::string_view num(data + 1,
                             static_cast<std::size_t>((lf - 1) - (data + 1)));
  std::int64_t parsed = 0;
  if (!redis::detail::ParseSignedNumber(num, &parsed)) {
    return FastStatus::kError;
  }
  if (prefix == ':') {
    *consumed = static_cast<std::size_t>((lf + 1) - data);
    return FastStatus::kOk;
  }

  if (parsed == -1) {
    *consumed = static_cast<std::size_t>((lf + 1) - data);
    return FastStatus::kOk;
  }
  if (!redis::detail::FitsSize(parsed)) return FastStatus::kError;
  const std::size_t bulk_len = static_cast<std::size_t>(parsed);
  if (bulk_len > limits.max_bulk_bytes) return FastStatus::kError;

  const char* body = lf + 1;
  const std::size_t avail = static_cast<std::size_t>(end - body);
  if (bulk_len > avail || avail - bulk_len < 2) {
    return capped ? FastStatus::kError : FastStatus::kNeedMore;
  }
  if (body[bulk_len] != '\r' || body[bulk_len + 1] != '\n') {
    return FastStatus::kError;
  }
  *consumed = static_cast<std::size_t>((body + bulk_len + 2) - data);
  return FastStatus::kOk;
}

}  // namespace

RespParser::RespParser() { setLimits(1024 * 1024, 1024, 8); }

void RespParser::setLimits(std::size_t max_bulk_bytes,
                           std::size_t max_array_elements,
                           std::size_t max_depth,
                           std::size_t max_frame_bytes) {
  limits_.max_bulk_bytes = max_bulk_bytes;
  limits_.max_array_elements = max_array_elements;
  limits_.max_depth = max_depth;
  max_frame_bytes_ = max_frame_bytes;
}

redis::RespResult RespParser::unpack(std::string_view input) {
  input = input.substr(0, max_frame_bytes_);
  // Every encoded RESP value occupies at least three bytes. A declaration
  // without its payload must not allocate an arena proportional to its count.
  const std::size_t max_slots = input.size() / 3 + 1;
  try {
    if (scratch_.empty()) scratch_.resize(std::min<std::size_t>(16, max_slots));
    for (;;) {
      const std::size_t slots = std::min(scratch_.size(), max_slots);
      auto result = redis::UnpackOne(input, scratch_.data(), slots, limits_);
      if (result.status == redis::RespStatus::kNoMemory) {
        if (slots < max_slots) {
          scratch_.resize(slots + std::min(slots, max_slots - slots));
          continue;
        }
        result.status = redis::RespStatus::kNeedMore;
      }
      if (result.status == redis::RespStatus::kNeedMore &&
          input.size() >= max_frame_bytes_) {
        result.status = redis::RespStatus::kError;
      }
      return result;
    }
  } catch (const std::bad_alloc&) {
    return {redis::RespStatus::kNoMemory, 0, nullptr, "scratch allocation failed"};
  }
}

ParseStatus RespParser::convert(redis::RespStatus status) const {
  switch (status) {
    case redis::RespStatus::kOk: return ParseStatus::kOk;
    case redis::RespStatus::kNeedMore: return ParseStatus::kNeedMore;
    case redis::RespStatus::kNoMemory: return ParseStatus::kNoMemory;
    case redis::RespStatus::kError: return ParseStatus::kError;
  }
  return ParseStatus::kError;
}

void RespParser::shrinkScratch() {
  constexpr std::size_t kMaxRetainedScratch = 4096;
  if (scratch_.capacity() > kMaxRetainedScratch) {
    std::vector<redis::RespValue>().swap(scratch_);
  }
}

ParseStatus RespParser::peekFrameView(IoBuffer& input, std::size_t offset,
                                      RespFrameView* out) {
  if (offset > input.readableBytes()) return ParseStatus::kError;
  if (offset == input.readableBytes()) return ParseStatus::kNeedMore;
  const std::string_view view = input.readableView().substr(offset);
  const FastStatus fast =
      FastPeekCommand(view, limits_, max_frame_bytes_, out);
  if (fast == FastStatus::kOk) return ParseStatus::kOk;
  if (fast == FastStatus::kNeedMore) return ParseStatus::kNeedMore;
  if (fast == FastStatus::kError) return ParseStatus::kError;

  auto result = unpack(view);
  if (result.status != redis::RespStatus::kOk) {
    if (result.status != redis::RespStatus::kNeedMore) shrinkScratch();
    return convert(result.status);
  }
  const redis::RespValue& value = *result.value;
  if (value.type != redis::RespType::kArray || value.element_count == 0 ||
      value.elements == nullptr) {
    shrinkScratch();
    return ParseStatus::kError;
  }
  for (std::size_t i = 0; i < value.element_count; ++i) {
    if (value.elements[i].type != redis::RespType::kBulkString) {
      shrinkScratch();
      return ParseStatus::kError;
    }
  }
  out->consumed = result.consumed;
  out->argc = value.element_count;
  out->command_name = value.elements[0].text;
  shrinkScratch();
  return ParseStatus::kOk;
}

ParseStatus RespParser::peekFrame(IoBuffer& input, std::size_t offset,
                                  RespFrameInfo* out) {
  RespFrameView view;
  const ParseStatus st = peekFrameView(input, offset, &view);
  if (st != ParseStatus::kOk) return st;
  out->consumed = view.consumed;
  out->argc = view.argc;
  out->command_name.assign(view.command_name.data(), view.command_name.size());
  return ParseStatus::kOk;
}

ParseStatus RespParser::nextReplyFrame(IoBuffer& input, BufferChain* out,
                                       std::size_t* consumed) {
  if (input.readableBytes() == 0) return ParseStatus::kNeedMore;
  const std::string_view view = input.readableView();
  std::size_t fast_consumed = 0;
  const FastStatus fast =
      FastScanScalarReply(view, limits_, max_frame_bytes_, &fast_consumed);
  if (fast == FastStatus::kOk) {
    *consumed = fast_consumed;
    *out = input.slicePrefix(fast_consumed);
    return ParseStatus::kOk;
  }
  if (fast == FastStatus::kNeedMore) return ParseStatus::kNeedMore;
  if (fast == FastStatus::kError) return ParseStatus::kError;

  auto result = unpack(view);
  if (result.status != redis::RespStatus::kOk) {
    if (result.status != redis::RespStatus::kNeedMore) shrinkScratch();
    return convert(result.status);
  }
  shrinkScratch();
  *consumed = result.consumed;
  *out = input.slicePrefix(result.consumed);
  return ParseStatus::kOk;
}

}  // namespace redis_proxy
