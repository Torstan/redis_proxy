#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>

#include "metrics.h"

namespace benchmark {

// Unifies worker wait-pacing policy: cross-platform post-activity busy-poll
// window and macOS adaptive nanosleep coalescing (mutually exclusive).
class WaitPacer {
 public:
  struct Plan {
    Clock::duration poll_delay{0};
    std::int64_t sleep_ns = 0;
    bool busy_polling = false;
  };

  WaitPacer(bool multi_threaded, std::size_t connection_count, bool coalesce_enabled,
            std::chrono::microseconds busy_poll_window) noexcept;

  bool coalesceEnabled() const noexcept {
#ifdef __APPLE__
    return coalesce_enabled_;
#else
    return false;
#endif
  }

  // Pure state transitions (no syscalls or sleeps; directly unit-testable).
  void onSend() noexcept { idle_since_ = Time::min(); }
  void onReady(std::size_t ready_count) noexcept;
  Plan planWait(bool can_busy_poll, bool can_coalesce, Time wake_at, Time now) noexcept;
  void onEmptyPoll(bool busy_polling) noexcept;

  // Side-effecting execution helpers invoked around PollSet::wait().
  static void sleepBeforePoll(std::int64_t sleep_ns) noexcept;
  void spinAfterEmptyPoll(Time wake_at) const noexcept;

 private:
  void resetCoalescer() noexcept;

  const bool multi_threaded_;
  const std::chrono::microseconds busy_poll_window_;
  Time idle_since_ = Time::min();
#ifdef __APPLE__
  const std::size_t connection_count_;
  const bool coalesce_enabled_;
  std::size_t last_ready_count_ = 0;
  std::size_t active_streak_ = 0;
  std::uint32_t coalesce_us_ = 0;
#endif
};

}  // namespace benchmark
