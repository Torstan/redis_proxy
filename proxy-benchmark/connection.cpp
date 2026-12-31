#include "connection.h"

#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <climits>
#include <limits>

#include "conn_util/socket_utils.h"

namespace benchmark {
namespace {

constexpr std::size_t kBatchFrames = std::min<std::size_t>(128, IOV_MAX);
constexpr std::size_t kIoBudget = 256 * 1024;

bool hasEvent(short revents, int mask) noexcept {
  return (static_cast<unsigned>(revents) & static_cast<unsigned>(mask)) != 0;
}

bool wouldBlock() noexcept { return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR; }

}  // namespace

Connection::Connection(const Options& options, const Workload& workload, PollSet::Slot poll_slot)
    : options_(options),
      workload_(workload),
      frame_bytes_(workload.frameBytes()),
      timeout_(options.timeout_ms),
      poll_slot_(poll_slot) {}

Connection::~Connection() {
  if (fd_ >= 0) {
    poll_slot_.detach();
    ::close(fd_);
    fd_ = -1;
  }
}

short Connection::events() const noexcept {
  return POLLIN | (connecting_ || write_blocked_ ? POLLOUT : 0);
}

void Connection::syncPoll() { poll_slot_.update(fd_, events()); }

std::size_t Connection::capacity() const noexcept {
  return ready() && !write_blocked_ && outstanding_ == 0 ? options_.pipeline_len : 0;
}

Time Connection::nextCheck(bool allow_connect) const noexcept {
  if (connecting_ || (fd_ < 0 && allow_connect)) return connect_timer_;
  return has_front_start_ ? front_start_.at + timeout_ : Time::max();
}

bool Connection::expired(Time now) const noexcept {
  return has_front_start_ && now - front_start_.at >= timeout_;
}

void Connection::pushStarts(Time at, std::size_t count) {
  if (!has_front_start_) {
    front_start_ = {at, count};
    has_front_start_ = true;
  } else {
    starts_.push_back({at, count});
  }
}

void Connection::close(Time now, Timeline& stats) {
  if (fd_ >= 0) {
    // Detach before ::close() so pending kqueue changes are dropped and a later
    // reconnect reusing the same fd number is always registered fresh.
    poll_slot_.detach();
    ::close(fd_);
    fd_ = -1;
  }
  if (has_front_start_) {
    const auto outcome =
        now - front_start_.at >= timeout_ ? Outcome::Timeout : Outcome::Disconnected;
    for (std::size_t i = 0; i < front_start_.count; ++i)
      stats.finish(now, front_start_.at, outcome);
    has_front_start_ = false;
  }
  for (const Starts& group : starts_) {
    const auto outcome = now - group.at >= timeout_ ? Outcome::Timeout : Outcome::Disconnected;
    for (std::size_t i = 0; i < group.count; ++i) stats.finish(now, group.at, outcome);
  }
  starts_.clear();
  outstanding_ = 0;
  partial_offset_ = 0;
  reply_stream_.reset();
  write_blocked_ = false;
  connecting_ = false;
  connect_timer_ = now + std::chrono::milliseconds(100);
}

void Connection::tick(Time now, bool allow_connect, Timeline& stats) {
  if ((connecting_ && now >= connect_timer_) || expired(now)) {
    close(now, stats);
  }
  if (!allow_connect || fd_ >= 0 || now < connect_timer_) return;
  sockaddr_in addr{};
  fd_ = conn_util::CreateTcpClientSocket();
  if (fd_ >= 0 && options_.server.toSockAddr(&addr)) {
    if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0) {
      syncPoll();
      return;
    }
    if (errno == EINPROGRESS || errno == EINTR) {
      connecting_ = true;
      connect_timer_ = now + timeout_;
      syncPoll();
      return;
    }
  }
  close(now, stats);
}

SendResult Connection::send(std::size_t permits, Time now, std::mt19937_64& rng, Timeline& stats,
                            std::vector<std::string>& frame_heads) {
  const std::size_t budget = std::min(permits, capacity());
  const bool dynamic = workload_.hasPlaceholders();
  const std::size_t batch_limit =
      std::min(kBatchFrames, std::max<std::size_t>(1, kIoBudget / frame_bytes_));
  SendResult result;
  while (result.started < budget) {
    const std::size_t count = std::min(budget - result.started, batch_limit);
    if (dynamic && frame_heads.size() < count) frame_heads.resize(count);
    iovec vec[kBatchFrames];
    std::size_t seeds[kBatchFrames];
    const std::size_t chunk_limit =
        count == 1 ? kIoBudget : std::numeric_limits<std::size_t>::max();
    for (std::size_t i = 0; i < count; ++i) {
      const std::size_t seed = dynamic ? static_cast<std::size_t>(rng()) : 0;
      seeds[i] = seed;
      const std::string_view frame =
          dynamic ? workload_.frame(seed, frame_heads[i]) : workload_.staticFrame();
      vec[i] = {const_cast<char*>(frame.data()), std::min(frame.size(), chunk_limit)};
    }
    if (result.started > 0) now = Clock::now();
    if (expired(now)) {
      close(now, stats);
      result.state_changed = true;
      break;
    }
    const ssize_t n = count == 1 ? ::write(fd_, vec[0].iov_base, vec[0].iov_len)
                                 : ::writev(fd_, vec, static_cast<int>(count));
    if (n <= 0) {
      if (n < 0 && wouldBlock()) {
        write_blocked_ = true;
        syncPoll();
      } else {
        close(now, stats);
      }
      result.state_changed = true;
      break;
    }
    const std::size_t complete = static_cast<std::size_t>(n) / frame_bytes_;
    partial_offset_ = static_cast<std::size_t>(n) % frame_bytes_;
    const std::size_t accepted = complete + (partial_offset_ != 0);
    pushStarts(now, accepted);
    outstanding_ += accepted;
    result.started += accepted;
    stats.started(now, accepted);
    if (complete) stats.sent(now, complete);
    if (partial_offset_) partial_seed_ = seeds[complete];
    if (complete < count) {
      write_blocked_ = true;
      syncPoll();
      result.state_changed = true;
      break;
    }
  }
  return result;
}

void Connection::finishPartial(Time now, Timeline& stats, std::string& partial_scratch) {
  write_blocked_ = false;
  if (!partial_offset_) return;
  const std::string_view frame = workload_.frame(partial_seed_, partial_scratch);
  const std::size_t len = std::min(frame.size() - partial_offset_, kIoBudget);
  const ssize_t n = ::write(fd_, frame.data() + partial_offset_, len);
  if (n > 0) {
    partial_offset_ += static_cast<std::size_t>(n);
    if (partial_offset_ == frame_bytes_) {
      partial_offset_ = 0;
      stats.sent(now, 1);
      return;
    }
  } else if (n == 0 || !wouldBlock()) {
    close(now, stats);
    return;
  }
  write_blocked_ = true;
}

bool Connection::parseReplies(std::string_view bytes, Time now, Timeline& stats) {
  const std::size_t reserved = partial_offset_ != 0 ? 1 : 0;
  const std::size_t allowed = outstanding_ > reserved ? outstanding_ - reserved : 0;
  return reply_stream_.consume(bytes, allowed, [this, now, &stats](bool is_error) {
    if (expired(now)) return false;
    stats.finish(now, front_start_.at, is_error ? Outcome::ReplyError : Outcome::Success);
    if (--front_start_.count == 0) {
      if (!starts_.empty()) {
        front_start_ = starts_.front();
        starts_.pop_front();
      } else {
        has_front_start_ = false;
      }
    }
    --outstanding_;
    return true;
  });
}

void Connection::readReplies(short revents, Time now, Timeline& stats) {
  char data[16 * 1024];
  std::size_t read_bytes = 0;
  while (read_bytes < kIoBudget) {
    const ssize_t n = ::read(fd_, data, sizeof(data));
    if (n > 0) {
      if (read_bytes > 0) now = Clock::now();
      if (parseReplies({data, static_cast<std::size_t>(n)}, now, stats)) {
        read_bytes += static_cast<std::size_t>(n);
        if (outstanding_ == 0 && !hasEvent(revents, POLLERR | POLLHUP)) return;
        continue;
      }
      close(now, stats);
      return;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && wouldBlock() && !hasEvent(revents, POLLERR | POLLHUP)) return;
    close(now, stats);
    return;
  }
}

bool Connection::onEvents(short revents, Time now, Timeline& stats, std::string& partial_scratch) {
  if (!revents || fd_ < 0) return false;
  if (hasEvent(revents, POLLNVAL) || expired(now)) {
    close(now, stats);
    return true;
  }
  bool state_changed = false;
  if (connecting_) {
    int error = 0;
    socklen_t len = sizeof(error);
    if (now >= connect_timer_ || getsockopt(fd_, SOL_SOCKET, SO_ERROR, &error, &len) ||
        error != 0) {
      close(now, stats);
      return true;
    }
    connecting_ = false;
    syncPoll();
    state_changed = true;
  }
  if (hasEvent(revents, POLLIN | POLLERR | POLLHUP)) {
    readReplies(revents, now, stats);
    if (fd_ < 0) return true;
  }
  if (ready() && hasEvent(revents, POLLOUT) && write_blocked_) {
    const Time before_write = Clock::now();
    if (expired(before_write)) {
      close(before_write, stats);
      return true;
    }
    finishPartial(before_write, stats, partial_scratch);
    if (fd_ < 0) return true;
    if (!write_blocked_) {
      syncPoll();
      state_changed = true;
    }
  }
  return state_changed;
}

}  // namespace benchmark
