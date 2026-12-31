#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "metrics.h"
#include "poll_set.h"
#include "workload.h"

namespace benchmark {

struct SendResult {
  std::size_t started = 0;
  bool state_changed = false;
};

// One I/O thread owns this socket and synchronizes readiness through its PollSet::Slot.
// Socket operations are nonblocking.
class Connection {
 public:
  Connection(const Options& options, const Workload& workload, PollSet::Slot poll_slot);
  ~Connection();
  Connection(const Connection&) = delete;
  Connection& operator=(const Connection&) = delete;

  bool ready() const noexcept { return fd_ >= 0 && !connecting_; }
  std::size_t outstanding() const noexcept { return outstanding_; }
  std::size_t capacity() const noexcept;
  Time nextCheck(bool allow_connect) const noexcept;
  void tick(Time now, bool allow_connect, Timeline& stats);
  // Returns true when fd, connect, or write-blocked state changed.
  bool onEvents(short revents, Time now, Timeline& stats, std::string& partial_scratch);
  SendResult send(std::size_t permits, Time now, std::mt19937_64& rng, Timeline& stats,
                  std::vector<std::string>& frame_heads);

 private:
  // Frames started by one writev share a timestamp, but are settled separately.
  struct Starts {
    Time at;
    std::size_t count;
  };

  const Options& options_;
  const Workload& workload_;
  const std::size_t frame_bytes_;
  const std::chrono::milliseconds timeout_;
  PollSet::Slot poll_slot_;
  int fd_ = -1;
  bool connecting_ = false;
  bool write_blocked_ = false;
  Time connect_timer_{};
  bool has_front_start_ = false;
  Starts front_start_{};
  std::deque<Starts> starts_;
  std::size_t outstanding_ = 0;
  std::size_t partial_seed_ = 0;
  std::size_t partial_offset_ = 0;
  std::uint64_t reply_items_left_ = 0;
  std::uint64_t reply_bulk_left_ = 0;
  bool reply_error_ = false;
  std::string incomplete_reply_;

  short events() const noexcept;
  void syncPoll();
  void pushStarts(Time at, std::size_t count);
  bool expired(Time now) const noexcept;
  void close(Time now, Timeline& stats);
  void finishPartial(Time now, Timeline& stats, std::string& partial_scratch);
  void readReplies(short revents, Time now, Timeline& stats);
  bool parseReplies(std::string_view bytes, Time now, Timeline& stats);
};

}  // namespace benchmark
