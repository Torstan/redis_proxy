#include "metrics.h"

#include <algorithm>
#include <cstring>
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
  addNs(raw_ns > 0 ? static_cast<Count>(raw_ns) : 0);
}

void Histogram::addNs(Count ns) {
  const unsigned shift = ns < 256 ? 0 : static_cast<unsigned>(56 - __builtin_clzll(ns));
  const std::size_t idx =
      static_cast<std::size_t>(shift) * 128 + static_cast<std::size_t>(ns >> shift);
  ++bins_[idx];
  if (idx < min_bin_) min_bin_ = idx;
  if (idx > max_bin_) max_bin_ = idx;
  ++count_;
  sum_ns_ += static_cast<double>(ns);
  max_ns_ = std::max(max_ns_, ns);
}

void Histogram::merge(const Histogram& other) {
  if (!other.count_) return;
  for (std::size_t i = other.min_bin_; i <= other.max_bin_; ++i) bins_[i] += other.bins_[i];
  if (other.min_bin_ < min_bin_) min_bin_ = other.min_bin_;
  if (other.max_bin_ > max_bin_) max_bin_ = other.max_bin_;
  count_ += other.count_;
  sum_ns_ += other.sum_ns_;
  max_ns_ = std::max(max_ns_, other.max_ns_);
}

void Histogram::reset() noexcept {
  if (count_ > 0) {
    std::memset(bins_.data() + min_bin_, 0, (max_bin_ - min_bin_ + 1) * sizeof(Count));
    min_bin_ = kBins;
    max_bin_ = 0;
    count_ = 0;
    sum_ns_ = 0;
    max_ns_ = 0;
  }
}

Count Histogram::percentileNs(unsigned per_ten_thousand) const {
  if (!count_) return 0;
  if (per_ten_thousand >= 10000) return max_ns_;
  Count rank =
      count_ / 10000 * per_ten_thousand + (count_ % 10000 * per_ten_thousand + 9999) / 10000;
  if (rank == 0) rank = 1;
  for (std::size_t i = min_bin_; i <= max_bin_; ++i) {
    if (bins_[i] < rank) {
      rank -= bins_[i];
      continue;
    }
    const unsigned shift = i < 256 ? 0 : static_cast<unsigned>(i / 128 - 1);
    const Count sub = static_cast<Count>(i - static_cast<std::size_t>(shift) * 128);
    const Count upper =
        (shift == 56 && sub == 255) ? std::numeric_limits<Count>::max() : ((sub + 1) << shift) - 1;
    return std::min(upper, max_ns_);
  }
  return max_ns_;
}

void Window::merge(const Window& other) {
  latency.merge(other.latency);
  started += other.started;
  sent += other.sent;
  failures.merge(other.failures);
  dropped += other.dropped;
}

void Window::reset() noexcept {
  latency.reset();
  started = 0;
  sent = 0;
  failures.reset();
  dropped = 0;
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
    window_.reset();
    end_ += std::chrono::seconds(1);
  } while (when >= end_);
}

void Timeline::close(Time when) {
  advance(when);
  reports_.publish(index_, window_);
}

}  // namespace benchmark
