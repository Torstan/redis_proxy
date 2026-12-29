#pragma once

#include <deque>
#include <random>
#include <string>
#include <vector>

#include "metrics.h"
#include "workload.h"

namespace benchmark {

// One I/O thread owns this socket and waits for events across all its connections.
// Socket operations are nonblocking.
class Connection {
 public:
  Connection(const Options& options, const Workload& workload);
  ~Connection();
  Connection(const Connection&) = delete;
  Connection& operator=(const Connection&) = delete;
  int fd() const { return fd_; }
  bool ready() const { return fd() >= 0 && !connecting_; }
  short events() const;
  size_t outstanding() const { return outstanding_; }
  size_t capacity() const;
  Time nextCheck(bool allow_connect) const;
  void tick(Time now, bool allow_connect, Timeline& stats);
  void onEvents(short revents, Time now, Timeline& stats, std::string& partial_scratch);
  size_t send(size_t permits, Time now, std::mt19937_64& rng, Timeline& stats,
              std::vector<std::string>& frame_heads);

 private:
  // Frames started by one writev share a timestamp, but are settled separately.
  struct Starts {
    Time at;
    size_t count;
  };

  const Options& options_;
  const Workload& workload_;
  const size_t frame_bytes_;
  const std::chrono::milliseconds timeout_;
  int fd_ = -1;
  bool connecting_ = false;
  bool write_blocked_ = false;
  Time connect_timer_{};
  bool has_front_start_ = false;
  Starts front_start_{};
  std::deque<Starts> starts_;
  size_t outstanding_ = 0;
  size_t partial_seed_ = 0;
  size_t partial_offset_ = 0;
  std::uint64_t reply_items_left_ = 0;
  std::uint64_t reply_bulk_left_ = 0;
  bool reply_error_ = false;
  std::string incomplete_reply_;

  void pushStarts(Time at, size_t count);
  bool expired(Time now) const;
  void close(Time now, Timeline& stats);
  void finishPartial(Time now, Timeline& stats, std::string& partial_scratch);
  void readReplies(short revents, Time now, Timeline& stats);
  bool parseReplies(std::string_view bytes, Time now, Timeline& stats);
};

}  // namespace benchmark
