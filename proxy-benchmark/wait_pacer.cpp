#include "wait_pacer.h"

#include <algorithm>

#ifdef __APPLE__
#include <ctime>
#endif

namespace benchmark {
namespace {

inline void cpuRelax() noexcept {
#if defined(__aarch64__)
  __asm__ __volatile__("yield" ::: "memory");
#elif defined(__x86_64__) || defined(__i386__)
  __asm__ __volatile__("pause" ::: "memory");
#endif
}

inline void paceSpinNs(std::uint64_t pause_ns) noexcept {
#ifdef __APPLE__
  const std::uint64_t until = clock_gettime_nsec_np(CLOCK_UPTIME_RAW) + pause_ns;
  while (clock_gettime_nsec_np(CLOCK_UPTIME_RAW) < until) {
#else
  const Time until = Clock::now() + std::chrono::nanoseconds(pause_ns);
  while (Clock::now() < until) {
#endif
#if defined(__aarch64__)
    __asm__ __volatile__("isb" ::: "memory");
#elif defined(__x86_64__) || defined(__i386__)
    __asm__ __volatile__("pause" ::: "memory");
#endif
  }
}

}  // namespace

WaitPacer::WaitPacer(bool multi_threaded, std::size_t connection_count, bool coalesce_enabled,
                     std::chrono::microseconds busy_poll_window) noexcept
    : multi_threaded_(multi_threaded),
      busy_poll_window_(busy_poll_window)
#ifdef __APPLE__
      ,
      connection_count_(connection_count),
      coalesce_enabled_(coalesce_enabled && multi_threaded && connection_count >= 4)
#endif
{
#ifndef __APPLE__
  (void)connection_count;
  (void)coalesce_enabled;
#endif
}

void WaitPacer::resetCoalescer() noexcept {
#ifdef __APPLE__
  active_streak_ = 0;
  coalesce_us_ = 0;
  last_ready_count_ = 0;
#endif
}

void WaitPacer::onReady(std::size_t ready_count) noexcept {
  idle_since_ = Time::min();
#ifdef __APPLE__
  last_ready_count_ = ready_count;
#else
  (void)ready_count;
#endif
}

void WaitPacer::onEmptyPoll(bool busy_polling) noexcept {
#ifdef __APPLE__
  if (!busy_polling) last_ready_count_ = 0;
#else
  (void)busy_polling;
#endif
}

WaitPacer::Plan WaitPacer::planWait(bool can_busy_poll, bool can_coalesce, Time wake_at,
                                    Time now) noexcept {
  Plan plan;
  plan.poll_delay = wake_at - now;
  if (busy_poll_window_.count() > 0 && can_busy_poll && plan.poll_delay > Clock::duration::zero()) {
    if (idle_since_ == Time::min()) {
      idle_since_ = now;
      plan.busy_polling = true;
    } else if (now - idle_since_ < busy_poll_window_) {
      plan.busy_polling = true;
    }
  }
  if (plan.busy_polling) {
    plan.poll_delay = Clock::duration::zero();
    resetCoalescer();
    return plan;
  }
#ifdef __APPLE__
  if (coalesce_enabled_) {
    if (!can_coalesce || last_ready_count_ == 0) {
      active_streak_ = 0;
      coalesce_us_ = 0;
      return plan;
    }
    const std::size_t target_batch = std::min<std::size_t>(connection_count_ * 3 / 4, 32);
    if (active_streak_ < 2) {
      ++active_streak_;
      return plan;
    }
    constexpr std::uint32_t kMinCoalesceUs = 50;
    constexpr std::uint32_t kMaxCoalesceUs = 100;
    constexpr std::uint32_t kStepUs = 25;
    if (last_ready_count_ >= target_batch) {
      coalesce_us_ = coalesce_us_ > kStepUs ? coalesce_us_ - kStepUs : 0;
    } else if (last_ready_count_ * 2 < target_batch) {
      if (coalesce_us_ < kMinCoalesceUs) {
        coalesce_us_ = kMinCoalesceUs;
      } else if (coalesce_us_ < kMaxCoalesceUs) {
        coalesce_us_ = std::min(kMaxCoalesceUs, coalesce_us_ + kStepUs);
      }
    }
    if (coalesce_us_ > 0 && wake_at > now) {
      const auto budget_ns =
          std::chrono::duration_cast<std::chrono::nanoseconds>(wake_at - now).count();
      plan.sleep_ns =
          std::min<std::int64_t>(static_cast<std::int64_t>(coalesce_us_) * 1000, budget_ns);
    }
  }
#else
  (void)can_coalesce;
#endif
  return plan;
}

void WaitPacer::sleepBeforePoll(std::int64_t sleep_ns) noexcept {
#ifdef __APPLE__
  if (sleep_ns > 0) {
    struct timespec ts{static_cast<time_t>(sleep_ns / 1000000000),
                       static_cast<long>(sleep_ns % 1000000000)};
    ::nanosleep(&ts, nullptr);
  }
#else
  (void)sleep_ns;
#endif
}

void WaitPacer::spinAfterEmptyPoll(Time wake_at) const noexcept {
  if (multi_threaded_) {
    const auto rem =
        std::chrono::duration_cast<std::chrono::nanoseconds>(wake_at - Clock::now()).count();
    if (rem > 0) paceSpinNs(std::min<std::uint64_t>(500, static_cast<std::uint64_t>(rem)));
  } else {
    cpuRelax();
  }
}

}  // namespace benchmark
