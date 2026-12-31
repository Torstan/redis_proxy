#include "reply_stream.h"

#include <algorithm>
#include <charconv>
#include <limits>

namespace benchmark {
namespace {

constexpr std::size_t kHeaderLimit = 64 * 1024;

}  // namespace

void RespReplyStream::reset() noexcept {
  items_left_ = 0;
  bulk_left_ = 0;
  reply_error_ = false;
  incomplete_.clear();
}

// Stream-consume any valid RESP2 reply in O(1) memory across recv boundaries.
// Top-level header parsing leaves items_left_/bulk_left_ at 0 until complete so
// split top-level headers (e.g. "*2\r" + "\n...") resume cleanly.
RespReplyStream::StepStatus RespReplyStream::step(std::string_view& bytes,
                                                  bool& is_error) noexcept {
  do {
    if (bulk_left_ > 0) {
      const std::size_t n = std::min<std::uint64_t>(bytes.size(), bulk_left_);
      if (n == 0) return StepStatus::kNeedMore;
      if (bulk_left_ >= 2 && bulk_left_ - 2 < n && bytes[bulk_left_ - 2] != '\r') {
        return StepStatus::kError;
      }
      if (n == bulk_left_ && bytes[n - 1] != '\n') return StepStatus::kError;
      bytes.remove_prefix(n);
      bulk_left_ -= n;
      if (bulk_left_ > 0) return StepStatus::kNeedMore;
      continue;
    }
    if (bytes.empty()) return StepStatus::kNeedMore;
    const auto lf = bytes.find('\n');
    if (lf == bytes.npos) {
      return bytes.size() < kHeaderLimit ? StepStatus::kNeedMore : StepStatus::kError;
    }
    if (lf < 2 || lf >= kHeaderLimit || bytes[lf - 1] != '\r') return StepStatus::kError;

    const bool top_level = (items_left_ == 0);
    const char prefix = bytes[0];
    const char* begin = bytes.data() + 1;
    const char* end = bytes.data() + lf - 1;
    if (prefix == '+' || prefix == '-') {
      if (top_level) reply_error_ = (prefix == '-');
      bytes.remove_prefix(lf + 1);
      if (!top_level) --items_left_;
    } else if (prefix == ':') {
      std::int64_t value = 0;
      const auto parsed = std::from_chars(begin, end, value);
      if (parsed.ec != std::errc{} || parsed.ptr != end) return StepStatus::kError;
      if (top_level) reply_error_ = false;
      bytes.remove_prefix(lf + 1);
      if (!top_level) --items_left_;
    } else if (prefix == '$') {
      std::int64_t len = 0;
      const auto parsed = std::from_chars(begin, end, len);
      if (parsed.ec != std::errc{} || parsed.ptr != end || len < -1) return StepStatus::kError;
      if (top_level) reply_error_ = false;
      bytes.remove_prefix(lf + 1);
      if (!top_level) --items_left_;
      if (len >= 0) bulk_left_ = static_cast<std::uint64_t>(len) + 2;
    } else if (prefix == '*') {
      std::int64_t count = 0;
      const auto parsed = std::from_chars(begin, end, count);
      if (parsed.ec != std::errc{} || parsed.ptr != end || count < -1) return StepStatus::kError;
      if (top_level) reply_error_ = false;
      bytes.remove_prefix(lf + 1);
      if (!top_level) --items_left_;
      if (count > 0) {
        const auto add = static_cast<std::uint64_t>(count);
        if (add > std::numeric_limits<std::uint64_t>::max() - items_left_) {
          return StepStatus::kError;
        }
        items_left_ += add;
      }
    } else {
      return StepStatus::kError;
    }
  } while (bulk_left_ > 0 || items_left_ > 0);
  is_error = reply_error_;
  reply_error_ = false;
  return StepStatus::kOk;
}

}  // namespace benchmark
