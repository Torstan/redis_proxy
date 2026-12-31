#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

namespace benchmark {

// O(1)-memory streaming RESP2 reply consumer across arbitrary read boundaries.
class RespReplyStream {
 public:
  void reset() noexcept;

  // Consumes up to max_replies complete RESP2 replies from bytes.
  // Calls on_reply(bool is_error) for each complete reply and stops immediately
  // (returning false) if on_reply returns false, on protocol error, or if any
  // unsolicited bytes remain once max_replies replies have been consumed.
  template <typename OnReply>
  bool consume(std::string_view bytes, std::size_t max_replies, OnReply&& on_reply) {
    const bool buffered = !incomplete_.empty();
    if (buffered) {
      if (!bytes.empty()) incomplete_.append(bytes.data(), bytes.size());
      bytes = incomplete_;
    }
    while (!bytes.empty()) {
      if (max_replies == 0) return false;
      bool is_error = false;
      const StepStatus status = step(bytes, is_error);
      if (status == StepStatus::kNeedMore) break;
      if (status != StepStatus::kOk) return false;
      --max_replies;
      if (!on_reply(is_error)) return false;
    }
    if (buffered) {
      incomplete_.erase(0, incomplete_.size() - bytes.size());
    } else if (!bytes.empty()) {
      incomplete_.assign(bytes.data(), bytes.size());
    }
    return true;
  }

 private:
  enum class StepStatus : std::uint8_t { kOk, kNeedMore, kError };

  StepStatus step(std::string_view& bytes, bool& is_error) noexcept;

  std::uint64_t items_left_ = 0;
  std::uint64_t bulk_left_ = 0;
  bool reply_error_ = false;
  std::string incomplete_;
};

}  // namespace benchmark
