#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>

namespace benchmark {

using Clock = std::chrono::steady_clock;
using Time = Clock::time_point;
using Count = std::uint64_t;

struct Grant {
  Count available;
  Count dropped;
};

class TokenBucket {
 public:
  static constexpr auto burstWindow = std::chrono::milliseconds(5);
  TokenBucket(Count rate, Time origin);
  Grant acquire(Time now, Count demand);
  Count discardThrough(Time cutoff);
  Time nextArrival() const;
  Count planned() const { return retired_.load(std::memory_order_relaxed); }

 private:
  Count arrivals(Time through) const;
  Grant retire(Count due, Count expired, Count demand);
  // Isolate the hot atomic cursor on its own cache line (128B on Apple Silicon).
  alignas(128) std::atomic<Count> retired_{0};
  [[maybe_unused]] std::array<char, 128 - sizeof(std::atomic<Count>)> retired_pad_{};
  const Count rate_;
  const Time origin_;
  const Count capacity_;
};

class Histogram {
 public:
  static constexpr std::size_t kBins = 128 * 58;

  void add(Clock::duration latency);
  void addNs(Count ns);
  void merge(const Histogram& other);
  void reset() noexcept;
  Count count() const { return count_; }
  double averageNs() const { return count_ ? sum_ns_ / static_cast<double>(count_) : 0.0; }
  Count maximumNs() const { return max_ns_; }
  // per_ten_thousand: 5000 = p50, 9900 = p99, 9990 = p99.9, 9999 = p99.99, 10000 = max.
  Count percentileNs(unsigned per_ten_thousand) const;

 private:
  // Exact 1 ns resolution for [0, 255] ns, then 128 subdivisions per power of two (<0.78% error)
  // covering the full 64-bit nanosecond range.
  std::array<Count, kBins> bins_{};
  std::size_t min_bin_ = kBins;
  std::size_t max_bin_ = 0;
  Count count_ = 0;
  double sum_ns_ = 0;
  Count max_ns_ = 0;
};

enum class Outcome : std::uint8_t { Success, ReplyError, Timeout, Disconnected };

struct Failures {
  Count reply = 0;
  Count timeout = 0;
  Count disconnected = 0;
  Count total() const { return reply + timeout + disconnected; }
  void merge(const Failures& other) {
    reply += other.reply;
    timeout += other.timeout;
    disconnected += other.disconnected;
  }
  void reset() noexcept {
    reply = 0;
    timeout = 0;
    disconnected = 0;
  }
};

struct Window {
  Histogram latency;
  Count started = 0;
  Count sent = 0;
  Failures failures;
  Count dropped = 0;
  void merge(const Window& other);
  void reset() noexcept;
};

// Each producer submits a sealed window once. The reporter reads a window
// only after every producer has crossed its ending boundary.
class Reports {
 public:
  void publish(Count index, const Window& window);
  bool take(Count index, std::size_t producers, Window& result);

 private:
  struct Row {
    Window window;
    std::size_t producers = 0;
  };
  std::mutex mutex_;
  std::map<Count, Row> rows_;
};

class Timeline {
 public:
  explicit Timeline(Reports& reports) : reports_(reports) {}
  void start(Time origin) { end_ = origin + std::chrono::seconds(1); }
  Time nextBoundary() const { return end_; }
  void advance(Time when) {
    if (when >= end_) rotate(when);
  }
  void close(Time when);
  void started(Time when, Count n = 1) {
    advance(when);
    window_.started += n;
  }
  void sent(Time when, Count n = 1) {
    advance(when);
    window_.sent += n;
  }
  void drop(Time when, Count n) {
    advance(when);
    window_.dropped += n;
  }
  void finish(Time when, Time started, Outcome outcome) {
    advance(when);
    window_.latency.add(when - started);
    switch (outcome) {
      case Outcome::Success:
        break;
      case Outcome::ReplyError:
        ++window_.failures.reply;
        break;
      case Outcome::Timeout:
        ++window_.failures.timeout;
        break;
      case Outcome::Disconnected:
        ++window_.failures.disconnected;
        break;
    }
  }

 private:
  void rotate(Time when);
  Reports& reports_;
  Time end_ = Time::max();
  Count index_ = 0;
  Window window_;
};

}  // namespace benchmark
