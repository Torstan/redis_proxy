#pragma once

#include "metrics.h"
#include "workload.h"
#include "redis_proxy/co_socket.h"

#include <deque>
#include <random>
#include <string>
#include <vector>

namespace benchmark {

// One I/O thread owns this socket and waits for events across all its connections.
// Socket operations are nonblocking.
class Connection {
public:
  Connection(const Options& options, const Workload& workload);
  int fd() const { return socket_.fd(); }
  bool ready() const { return fd() >= 0 && !connecting_; }
  short events() const;
  size_t outstanding() const { return outstanding_; }
  size_t capacity() const;
  Time nextCheck(bool allow_connect) const;
  void tick(Time now, bool allow_connect, Timeline& stats);
  void onEvents(short revents, Timeline& stats);
  size_t send(size_t permits, size_t first_set_key, std::mt19937_64& get_rng, Timeline& stats,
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
  redis_proxy::CoSocket socket_;
  bool connecting_ = false;
  bool write_blocked_ = false;
  Time connect_timer_{};
  std::deque<Starts> starts_;
  size_t outstanding_ = 0;
  size_t partial_key_ = 0;
  size_t partial_offset_ = 0;
  std::uint64_t get_bulk_left_ = 0;
  std::string incomplete_reply_;

  bool expired(Time now) const;
  void close(Time now, Timeline& stats);
  void finishPartial(Timeline& stats);
  void readReplies(short revents, Timeline& stats);
  bool parseReplies(std::string_view bytes, Timeline& stats);
};

}  // namespace benchmark
