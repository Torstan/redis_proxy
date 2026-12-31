#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "connection.h"
#include "metrics.h"
#include "poll_set.h"
#include "wait_pacer.h"
#include "workload.h"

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
  void run();
  void markIdle(std::size_t index) noexcept;
  std::size_t popIdle() noexcept;
  void claim(Time through, Count capacity, Time now);
  Count dispatch(Count permits, Time send_now);

  RunState& run_;
  Timeline stats_;
  // poll_ MUST outlive connections_ because each Connection holds a PollSet::Slot.
  PollSet poll_;
  std::vector<std::unique_ptr<Connection>> connections_;
  std::vector<std::string> frame_heads_;
  std::vector<std::size_t> idle_ring_;
  std::vector<std::uint8_t> in_idle_;
  std::size_t idle_head_ = 0;
  std::size_t idle_tail_ = 0;
  std::size_t idle_count_ = 0;
  std::mt19937_64 rng_;
  const std::size_t pipeline_len_;
  Time earliest_check_ = Time::min();
  bool need_full_scan_ = true;
  WaitPacer pacer_;
  std::atomic<bool> ready_{false}, drained_{false}, failed_{false};
  std::string error_;
  std::thread thread_;
};

}  // namespace benchmark
