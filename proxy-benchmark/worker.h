#pragma once

#include <atomic>
#include <memory>
#include <optional>
#include <random>
#include <thread>
#include <vector>

#include "connection.h"
#include "metrics.h"

namespace benchmark {

enum class Stage : std::uint8_t { Prepare, Measure, Drain, Finish, Abort };
struct RunState {
  explicit RunState(const std::atomic<bool>& interrupt) : interrupt_(interrupt) {}
  Time cutoff();
  // Stage transitions publish the bucket and the corresponding time bounds.
  std::optional<TokenBucket> bucket;
  Time start, deadline, finish;
  std::atomic<Stage> stage{Stage::Prepare};

 private:
  const std::atomic<bool>& interrupt_;
  std::atomic<Time> interrupted_at_{Time::max()};
};

class Worker {
 public:
  Worker(const Options&, const Workload&, std::size_t index, RunState&, Reports&);
  ~Worker();
  void launch();
  void wake();
  void join();
  bool ready() const { return ready_.load(); }
  bool drained() const { return drained_.load(); }
  bool failed() const { return failed_.load(); }
  const std::string& error() const { return error_; }

 private:
  class WorkerPoll;
  class Coalescer {
   public:
#ifdef __APPLE__
    explicit Coalescer(bool enabled) : enabled_(enabled) {}
    bool enabled() const noexcept { return enabled_; }
    void reset() noexcept {
      active_streak_ = 0;
      coalesce_us_ = 0;
      last_ready_count_ = 0;
    }
    void onReady(std::size_t ready_count) noexcept { last_ready_count_ = ready_count; }
    void maybeSleep(bool active, std::size_t conns, Time wake_at, Time& wait_now,
                    Clock::duration& poll_delay) noexcept;

   private:
    bool enabled_;
    std::size_t last_ready_count_ = 0;
    std::size_t active_streak_ = 0;
    std::uint32_t coalesce_us_ = 0;
#else
    explicit Coalescer(bool) {}
    static constexpr bool enabled() noexcept { return false; }
    void reset() noexcept {}
    void onReady(std::size_t) noexcept {}
    void maybeSleep(bool, std::size_t, Time, Time&, Clock::duration&) noexcept {}
#endif
  };
  void run();
  void markIdle(std::size_t index);
  std::size_t popIdle();
  void claim(Time through, Count capacity, Time now);
  Count dispatch(Count permits, Time send_now);
  RunState& run_;
  Timeline stats_;
  std::vector<std::unique_ptr<Connection>> connections_;
  std::unique_ptr<WorkerPoll> poll_;
  std::vector<std::string> frame_heads_;
  std::vector<std::size_t> idle_ring_;
  std::vector<std::uint8_t> in_idle_;
  std::size_t idle_head_ = 0, idle_tail_ = 0, idle_count_ = 0;
  std::mt19937_64 rng_;
  const std::size_t pipeline_len_;
  const std::chrono::milliseconds timeout_;
  Time earliest_check_ = Time::min();
  bool need_full_scan_ = true;
  const bool multi_threaded_;
  const std::chrono::microseconds busy_poll_window_;
  Time idle_since_ = Time::min();
  Coalescer coalescer_;
  std::atomic<bool> ready_{false}, drained_{false}, failed_{false};
  std::string error_;
  std::thread thread_;
};

}  // namespace benchmark
