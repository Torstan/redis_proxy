#include "connection.h"

#include "conn_util/socket_utils.h"
#include "redis/resp.h"

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <climits>
#include <limits>
#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>
#include <vector>

namespace benchmark {
namespace {

constexpr size_t kFrameParts = std::tuple_size<Workload::Frame>::value;
constexpr size_t kBatchFrames = std::min<size_t>(128, IOV_MAX / kFrameParts);
constexpr size_t kIoBudget = 256 * 1024;
constexpr size_t kUnexpectedLimit = 64 * 1024;

int frameVectors(iovec* out, const Workload::Frame& frame, size_t skip = 0,
                 size_t limit = std::numeric_limits<size_t>::max()) {
  int count = 0;
  for (auto part : frame) {
    if (limit == 0) break;
    if (skip >= part.size()) {
      skip -= part.size();
      continue;
    }
    part.remove_prefix(skip);
    const size_t take = std::min(part.size(), limit);
    out[count++] = {const_cast<char*>(part.data()), take};
    limit -= take;
    skip = 0;
  }
  return count;
}

bool wouldBlock() {
  return errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR;
}

// GET only needs the completion time. Consume the payload as it arrives, keeping
// the number of remaining bytes (including the final CRLF) across recv calls.
redis::RespStatus consumeGetBulk(std::string_view& bytes, std::uint64_t& remaining) {
  using Status = redis::RespStatus;
  if (remaining == 0) {
    const auto lf = bytes.find('\n');
    if (lf == bytes.npos) return bytes.size() < kUnexpectedLimit ? Status::kNeedMore : Status::kError;
    if (lf < 3 || lf >= kUnexpectedLimit || bytes[lf - 1] != '\r') return Status::kError;
    std::int64_t size;
    const char* end = bytes.data() + lf - 1;
    const auto parsed = std::from_chars(bytes.data() + 1, end, size);
    if (parsed.ec != std::errc{} || parsed.ptr != end || size < -1) return Status::kError;
    bytes.remove_prefix(lf + 1);
    if (size == -1) return Status::kOk;
    remaining = static_cast<std::uint64_t>(size) + 2;
  }
  const size_t n = std::min<std::uint64_t>(bytes.size(), remaining);
  if (remaining >= 2 && remaining - 2 < n && bytes[remaining - 2] != '\r') return Status::kError;
  if (n == remaining && bytes[n - 1] != '\n') return Status::kError;
  bytes.remove_prefix(n);
  remaining -= n;
  return remaining == 0 ? Status::kOk : Status::kNeedMore;
}

// Stream-consume any valid RESP2 reply for --cmd in O(1) memory across recv boundaries.
redis::RespStatus consumeCustomReply(std::string_view& bytes, std::uint64_t& items_left,
                                     std::uint64_t& bulk_left, bool& is_error) {
  using Status = redis::RespStatus;
  if (items_left == 0 && bulk_left == 0) {
    items_left = 1;
    is_error = bytes.front() == '-';
  }
  while (bulk_left > 0 || items_left > 0) {
    if (bulk_left > 0) {
      const size_t n = std::min<std::uint64_t>(bytes.size(), bulk_left);
      if (n == 0) return Status::kNeedMore;
      if (bulk_left >= 2 && bulk_left - 2 < n && bytes[bulk_left - 2] != '\r') return Status::kError;
      if (n == bulk_left && bytes[n - 1] != '\n') return Status::kError;
      bytes.remove_prefix(n);
      bulk_left -= n;
      if (bulk_left > 0) return Status::kNeedMore;
      continue;
    }
    if (bytes.empty()) return Status::kNeedMore;
    const auto lf = bytes.find('\n');
    if (lf == bytes.npos) return bytes.size() < kUnexpectedLimit ? Status::kNeedMore : Status::kError;
    if (lf < 2 || lf >= kUnexpectedLimit || bytes[lf - 1] != '\r') return Status::kError;
    const char prefix = bytes[0];
    const char* begin = bytes.data() + 1;
    const char* end = bytes.data() + lf - 1;
    if (prefix == '+' || prefix == '-') {
      bytes.remove_prefix(lf + 1);
      --items_left;
    } else if (prefix == ':') {
      std::int64_t value = 0;
      const auto parsed = std::from_chars(begin, end, value);
      if (parsed.ec != std::errc{} || parsed.ptr != end) return Status::kError;
      bytes.remove_prefix(lf + 1);
      --items_left;
    } else if (prefix == '$') {
      std::int64_t len = 0;
      const auto parsed = std::from_chars(begin, end, len);
      if (parsed.ec != std::errc{} || parsed.ptr != end || len < -1) return Status::kError;
      bytes.remove_prefix(lf + 1);
      --items_left;
      if (len >= 0) bulk_left = static_cast<std::uint64_t>(len) + 2;
    } else if (prefix == '*') {
      std::int64_t count = 0;
      const auto parsed = std::from_chars(begin, end, count);
      if (parsed.ec != std::errc{} || parsed.ptr != end || count < -1) return Status::kError;
      bytes.remove_prefix(lf + 1);
      --items_left;
      if (count > 0) {
        const auto add = static_cast<std::uint64_t>(count);
        if (add > std::numeric_limits<std::uint64_t>::max() - items_left) return Status::kError;
        items_left += add;
      }
    } else {
      return Status::kError;
    }
  }
  return Status::kOk;
}

}  // namespace

Connection::Connection(const Options& options, const Workload& workload)
    : options_(options), workload_(workload),
      frame_bytes_(workload.frameBytes()),
      timeout_(options.timeout_ms) {}

Connection::~Connection() {
  if (fd_ >= 0) ::close(fd_);
}

short Connection::events() const {
  return POLLIN | (connecting_ || write_blocked_ ? POLLOUT : 0);
}

size_t Connection::capacity() const {
  return ready() && !write_blocked_ && outstanding_ == 0 ? options_.pipeline_len : 0;
}

Time Connection::nextCheck(bool allow_connect) const {
  if (connecting_ || (fd() < 0 && allow_connect)) return connect_timer_;
  return has_front_start_ ? front_start_.at + timeout_ : Time::max();
}

bool Connection::expired(Time now) const {
  return has_front_start_ && now - front_start_.at >= timeout_;
}

void Connection::pushStarts(Time at, size_t count) {
  if (!has_front_start_) {
    front_start_ = {at, count};
    has_front_start_ = true;
  } else {
    starts_.push_back({at, count});
  }
}

void Connection::close(Time now, Timeline& stats) {
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
  if (has_front_start_) {
    auto outcome = now - front_start_.at >= timeout_ ? Outcome::Timeout : Outcome::Disconnected;
    for (size_t i = 0; i < front_start_.count; ++i) stats.finish(now, front_start_.at, outcome);
    has_front_start_ = false;
  }
  for (const Starts& group : starts_) {
    auto outcome = now - group.at >= timeout_ ? Outcome::Timeout : Outcome::Disconnected;
    for (size_t i = 0; i < group.count; ++i) stats.finish(now, group.at, outcome);
  }
  starts_.clear();
  outstanding_ = 0;
  partial_offset_ = 0;
  get_bulk_left_ = 0;
  custom_items_left_ = 0;
  custom_bulk_left_ = 0;
  custom_reply_error_ = false;
  incomplete_reply_.clear();
  write_blocked_ = false;
  connecting_ = false;
  connect_timer_ = now + std::chrono::milliseconds(100);
}

void Connection::tick(Time now, bool allow_connect, Timeline& stats) {
  if ((connecting_ && now >= connect_timer_) || expired(now)) {
    close(now, stats);
  }
  if (!allow_connect || fd() >= 0 || now < connect_timer_) return;
  sockaddr_in addr{};
  fd_ = conn_util::CreateTcpClientSocket();
  if (fd() >= 0 && options_.server.toSockAddr(&addr)) {
    if (::connect(fd(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0) return;
    if (errno == EINPROGRESS || errno == EINTR) {
      connecting_ = true;
      connect_timer_ = now + timeout_;
      return;
    }
  }
  close(now, stats);
}

size_t Connection::send(size_t permits, size_t first_set_key, Time now, std::mt19937_64& get_rng,
                        Timeline& stats, std::vector<std::string>& frame_heads) {
  const size_t budget = std::min(permits, capacity());
  const bool random_get = options_.command == Command::Get && options_.key_count > 1;
  std::uniform_int_distribution<size_t> get_key(0, options_.key_count - 1);
  const size_t batch_limit = std::min(kBatchFrames,
                                     std::max<size_t>(1, kIoBudget / frame_bytes_));
  size_t started = 0;
  while (started < budget) {
    const size_t count = std::min(budget - started, batch_limit);
    if (frame_heads.size() < count) frame_heads.resize(count);
    iovec vec[kBatchFrames * kFrameParts];
    size_t keys[kBatchFrames];
    int nvec = 0;
    for (size_t i = 0; i < count; ++i) {
      size_t key = 0;
      if (options_.command == Command::Custom) key = static_cast<size_t>(get_rng());
      else if (random_get) key = get_key(get_rng);
      else if (options_.command == Command::Set) key = first_set_key + started + i;
      keys[i] = key;
      const size_t chunk_limit = count == 1 ? kIoBudget : std::numeric_limits<size_t>::max();
      nvec += frameVectors(vec + nvec, workload_.frame(key, frame_heads[i]), 0, chunk_limit);
    }
    if (started > 0) now = Clock::now();
    if (expired(now)) {
      close(now, stats);
      break;
    }
    const ssize_t n = nvec == 1 ? ::write(fd(), vec[0].iov_base, vec[0].iov_len)
                                : ::writev(fd(), vec, nvec);
    if (n <= 0) {
      if (n < 0 && wouldBlock()) write_blocked_ = true;
      else close(now, stats);
      break;
    }
    const size_t complete = static_cast<size_t>(n) / frame_bytes_;
    partial_offset_ = static_cast<size_t>(n) % frame_bytes_;
    const size_t accepted = complete + (partial_offset_ != 0);
    pushStarts(now, accepted);
    outstanding_ += accepted;
    started += accepted;
    stats.started(now, accepted);
    if (complete) stats.sent(now, complete);
    if (partial_offset_) partial_key_ = keys[complete];
    if (complete < count) {
      write_blocked_ = true;
      break;
    }
  }
  return started;
}

void Connection::finishPartial(Time now, Timeline& stats) {
  write_blocked_ = false;
  if (!partial_offset_) return;
  std::string head;
  iovec vec[kFrameParts];
  const int count = frameVectors(vec, workload_.frame(partial_key_, head),
                                 partial_offset_, kIoBudget);
  const ssize_t n = count == 1 ? ::write(fd(), vec[0].iov_base, vec[0].iov_len)
                               : ::writev(fd(), vec, count);
  if (n > 0) {
    partial_offset_ += static_cast<size_t>(n);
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
  const bool buffered = !incomplete_reply_.empty();
  if (buffered) {
    incomplete_reply_.append(bytes.data(), bytes.size());
    bytes = incomplete_reply_;
  }
  // A well-framed unexpected reply still occupies exactly one FIFO position.
  const redis::RespLimits limits{kUnexpectedLimit, kUnexpectedLimit / 3, 8};
  while (!bytes.empty()) {
    if (outstanding_ <= (partial_offset_ != 0)) return false;
    auto outcome = Outcome::Success;
    if (options_.command == Command::Custom) {
      auto status = consumeCustomReply(bytes, custom_items_left_, custom_bulk_left_, custom_reply_error_);
      if (status == redis::RespStatus::kNeedMore) break;
      if (status != redis::RespStatus::kOk) return false;
      if (custom_reply_error_) outcome = Outcome::ReplyError;
    } else if (options_.command == Command::Get && (get_bulk_left_ || bytes.front() == '$')) {
      auto status = consumeGetBulk(bytes, get_bulk_left_);
      if (status == redis::RespStatus::kNeedMore) break;
      if (status != redis::RespStatus::kOk) return false;
    } else {
      redis::RespValue value;
      const size_t max_frame = bytes.front() == '$' ? kUnexpectedLimit + 32 : kUnexpectedLimit;
      auto frame = bytes.substr(0, max_frame);
      auto reply = redis::UnpackOne(frame, &value, 1, limits);
      if (reply.status == redis::RespStatus::kNoMemory) {
        // Only an unexpected array needs element scratch.
        std::vector<redis::RespValue> elements(frame.size() / 3 + 1);
        reply = redis::UnpackOne(frame, elements.data(), elements.size(), limits);
        value.type = redis::RespType::kArray;
        if (reply.status == redis::RespStatus::kNoMemory) reply.status = redis::RespStatus::kNeedMore;
      }
      if (reply.status == redis::RespStatus::kNeedMore) {
        if (bytes.size() >= max_frame) return false;
        break;
      }
      if (reply.status != redis::RespStatus::kOk) return false;
      const bool ok = value.type == redis::RespType::kSimpleString &&
                      ((options_.command == Command::Ping && value.text == "PONG") ||
                       (options_.command == Command::Set && value.text == "OK"));
      if (!ok) outcome = Outcome::ReplyError;
      bytes.remove_prefix(reply.consumed);
    }
    if (expired(now)) return false;
    stats.finish(now, front_start_.at, outcome);
    if (--front_start_.count == 0) {
      if (!starts_.empty()) {
        front_start_ = starts_.front();
        starts_.pop_front();
      } else {
        has_front_start_ = false;
      }
    }
    --outstanding_;
  }
  if (buffered) incomplete_reply_.erase(0, incomplete_reply_.size() - bytes.size());
  else if (!bytes.empty()) incomplete_reply_.assign(bytes.data(), bytes.size());
  return true;
}

void Connection::readReplies(short revents, Time now, Timeline& stats) {
  char data[16 * 1024];
  size_t read_bytes = 0;
  while (read_bytes < kIoBudget) {
    const ssize_t n = ::read(fd(), data, sizeof(data));
    if (n > 0) {
      if (read_bytes > 0) now = Clock::now();
      if (parseReplies({data, static_cast<size_t>(n)}, now, stats)) {
        read_bytes += static_cast<size_t>(n);
        if (outstanding_ == 0 && !(revents & (POLLERR | POLLHUP))) return;
        continue;
      }
      close(now, stats);
      return;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && wouldBlock() && !(revents & (POLLERR | POLLHUP))) return;
    close(now, stats);
    return;
  }
}

void Connection::onEvents(short revents, Time now, Timeline& stats) {
  if (!revents || fd() < 0) return;
  if ((revents & POLLNVAL) || expired(now)) {
    close(now, stats);
    return;
  }
  if (connecting_) {
    int error = 0;
    socklen_t len = sizeof(error);
    if (now >= connect_timer_ || getsockopt(fd(), SOL_SOCKET, SO_ERROR, &error, &len) ||
        error != 0) {
      close(now, stats);
      return;
    }
    connecting_ = false;
  }
  if (revents & (POLLIN | POLLERR | POLLHUP)) readReplies(revents, now, stats);
  if (ready() && (revents & POLLOUT) && write_blocked_) {
    const Time before_write = Clock::now();
    if (expired(before_write)) close(before_write, stats);
    else finishPartial(before_write, stats);
  }
}

}  // namespace benchmark
