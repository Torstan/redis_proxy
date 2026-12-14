#include "metrics.h"

#include <algorithm>
#include <limits>

namespace benchmark {

TokenBucket::TokenBucket(Count rate, Time origin)
    : rate_(rate),
      origin_(origin),
      capacity_(
          static_cast<Count>((static_cast<__uint128_t>(rate) * burstWindow.count() + 999) / 1000)) {
  static_assert(std::atomic<Count>::is_always_lock_free, "permit claims must be lock-free");
}

Count TokenBucket::arrivals(Time through) const {
  if (through <= origin_) return 0;
  const auto ns = static_cast<Count>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(through - origin_).count());
  constexpr Count kNsPerSec = 1000000000ULL;
  if (rate_ <= std::numeric_limits<Count>::max() / kNsPerSec) {
    const Count sec = ns / kNsPerSec;
    const Count rem = ns % kNsPerSec;
    return sec * rate_ + (rem * rate_) / kNsPerSec;
  }
  const __uint128_t total = static_cast<__uint128_t>(ns) * rate_ / kNsPerSec;
  if (total >= std::numeric_limits<Count>::max()) return std::numeric_limits<Count>::max();
  return static_cast<Count>(total);
}

Grant TokenBucket::retire(Count due, Count expired, Count demand) {
  Count cursor = planned();
  while (cursor < due) {
    const Count first = std::max(cursor, expired);
    const Count take = std::min(demand, due - first);
    const Count next = first + take;
    if (next == cursor) break;
    if (retired_.compare_exchange_weak(cursor, next, std::memory_order_relaxed))
      return {take, first - cursor};
  }
  return {};
}

Grant TokenBucket::acquire(Time now, Count demand) {
  const Count due = arrivals(now);
  return retire(due, due - std::min(due, capacity_), demand);
}

Count TokenBucket::discardThrough(Time cutoff) {
  const Count due = arrivals(cutoff);
  return retire(due, due, 0).dropped;
}

Time TokenBucket::nextArrival() const {
  const auto next = static_cast<__uint128_t>(planned()) + 1;
  const auto ns = (next * 1000000000 + rate_ - 1) / rate_;
  return origin_ + std::chrono::nanoseconds(static_cast<std::int64_t>(ns));
}

void Histogram::add(Clock::duration latency) {
  const auto raw_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(latency).count();
  const Count ns = raw_ns > 0 ? static_cast<Count>(raw_ns) : 0;
  const Count us = ns / 1000;
  unsigned shift = us < 256 ? 0 : 56 - __builtin_clzll(us);
  ++bins_[shift * 128 + (us >> shift)];
  ++count_;
  sum_ns_ += ns;
  max_ns_ = std::max(max_ns_, ns);
}

void Histogram::merge(const Histogram& other) {
  if (!other.count_) return;
  for (std::size_t i = 0; i < bins_.size(); ++i) bins_[i] += other.bins_[i];
  count_ += other.count_;
  sum_ns_ += other.sum_ns_;
  max_ns_ = std::max(max_ns_, other.max_ns_);
}

double Histogram::percentile(unsigned per_mille) const {
  if (!count_) return 0;
  Count rank = count_ / 1000 * per_mille + (count_ % 1000 * per_mille + 999) / 1000;
  if (rank == 0) rank = 1;
  for (std::size_t i = 0; i < bins_.size(); ++i) {
    if (bins_[i] < rank) {
      rank -= bins_[i];
      continue;
    }
    const unsigned shift = i < 256 ? 0 : static_cast<unsigned>(i / 128 - 1);
    const Count upper = ((static_cast<Count>(i - shift * 128) + 1) << shift) - 1;
    return std::min<double>(upper, maximumUs());
  }
  return maximumUs();
}

void Window::merge(const Window& other) {
  latency.merge(other.latency);
  started += other.started;
  sent += other.sent;
  failures.merge(other.failures);
  dropped += other.dropped;
}

void Reports::publish(Count index, const Window& window) {
  std::lock_guard<std::mutex> lock(mutex_);
  Row& row = rows_[index];
  row.window.merge(window);
  ++row.producers;
}

bool Reports::take(Count index, std::size_t producers, Window& result) {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = rows_.find(index);
  if (it == rows_.end() || it->second.producers != producers) return false;
  result = it->second.window;
  rows_.erase(it);
  return true;
}

void Timeline::rotate(Time when) {
  do {
    reports_.publish(index_++, window_);
    window_ = {};
    end_ += std::chrono::seconds(1);
  } while (when >= end_);
}

void Timeline::close(Time when) {
  advance(when);
  reports_.publish(index_, window_);
}

}  // namespace benchmark
