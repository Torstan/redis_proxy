#pragma once

#include "connection.h"
#include "metrics.h"

#include <atomic>
#include <memory>
#include <optional>
#include <random>
#include <thread>
#include <vector>

namespace benchmark {

enum class Stage { Prepare, Measure, Drain, Finish, Abort };
struct RunState {
  explicit RunState(const std::atomic<bool>& interrupt) : interrupt_(interrupt) {}
  Time cutoff();
  std::atomic<Stage> stage{Stage::Prepare};
  // Stage transitions publish the bucket and the corresponding time bounds.
  Time start, deadline, finish;
  std::optional<TokenBucket> bucket;
  std::atomic<Count> unreserved_set{0};

private:
  const std::atomic<bool>& interrupt_;
  std::atomic<Time> interrupted_at_{Time::max()};
};

class Worker {
public:
  Worker(const Options&, const Workload&, std::size_t index,
         RunState&, Reports&);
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
  std::mt19937_64 get_rng_;
  const std::size_t pipeline_len_;
  const std::chrono::milliseconds timeout_;
  const bool single_pass_set_;
  std::size_t next_set_key_ = 0, set_end_ = 0;
  Time earliest_check_ = Time::min();
  bool need_full_scan_ = true;
#ifdef __APPLE__
  const bool multi_threaded_;
  std::size_t last_ready_count_ = 0;
  std::size_t active_streak_ = 0;
  std::uint32_t coalesce_us_ = 0;
#endif
  std::atomic<bool> ready_{false}, drained_{false}, failed_{false};
  std::string error_;
  std::thread thread_;
};

}  // namespace benchmark
