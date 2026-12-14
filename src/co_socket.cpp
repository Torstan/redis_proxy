#include "redis_proxy/co_socket.h"

#include <dlfcn.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>

#include "co_routine.h"

namespace redis_proxy {
namespace {

constexpr int kWriteVectors = 64;

using ReadFn = ssize_t (*)(int, void*, std::size_t);
using WriteFn = ssize_t (*)(int, const void*, std::size_t);

ssize_t RawRead(int fd, void* buf, std::size_t len) {
#if defined(RTLD_NEXT)
  static const ReadFn fn = []() {
    auto resolved = reinterpret_cast<ReadFn>(::dlsym(RTLD_NEXT, "read"));
    return resolved ? resolved : &::read;
  }();
  return fn(fd, buf, len);
#else
  return ::read(fd, buf, len);
#endif
}

ssize_t RawWrite(int fd, const void* buf, std::size_t len) {
#if defined(RTLD_NEXT)
  static const WriteFn fn = []() {
    auto resolved = reinterpret_cast<WriteFn>(::dlsym(RTLD_NEXT, "write"));
    return resolved ? resolved : &::write;
  }();
  return fn(fd, buf, len);
#else
  return ::write(fd, buf, len);
#endif
}

int AppendVectors(iovec* out, int room, const BufferChain& chain, std::size_t index,
                  std::size_t offset) {
  const std::size_t total = chain.sliceCount();
  int used = 0;
  for (; index < total && used < room; ++index) {
    const auto& slice = chain.sliceAt(index);
    const auto size = slice.size();
    if (size > offset) {
      out[used++] = {const_cast<char*>(slice.data() + offset), size - offset};
    }
    offset = 0;
  }
  return used;
}

Status WriteOnce(int fd, const iovec* vec, int count, std::size_t* written) {
  *written = 0;
  if (count == 0) return Status::Ok();
  ssize_t n;
  if (count == 1) {
    do {
      n = RawWrite(fd, vec[0].iov_base, vec[0].iov_len);
    } while (n < 0 && errno == EINTR);
  } else {
    do {
      n = ::writev(fd, vec, count);
    } while (n < 0 && errno == EINTR);
  }
  if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return Status::Ok();
  if (n <= 0) return Status::IoError(n == 0 ? "zero write" : std::strerror(errno));
  *written = static_cast<std::size_t>(n);
  return Status::Ok();
}

}  // namespace

CoSocket::CoSocket(int fd) : fd_(fd) {}

CoSocket::~CoSocket() { close(); }

CoSocket::CoSocket(CoSocket&& other) noexcept
    : fd_(other.fd_), watcher_(std::move(other.watcher_)) {
  other.fd_ = -1;
}

CoSocket& CoSocket::operator=(CoSocket&& other) noexcept {
  if (this != &other) {
    close();
    fd_ = other.fd_;
    watcher_ = std::move(other.watcher_);
    other.fd_ = -1;
  }
  return *this;
}

int CoSocket::release() {
  watcher_.detach();
  int fd = fd_;
  fd_ = -1;
  return fd;
}

void CoSocket::reset(int fd) {
  close();
  fd_ = fd;
}

void CoSocket::close() {
  watcher_.detach();
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
}

void CoSocket::shutdown() {
  if (fd_ >= 0) ::shutdown(fd_, SHUT_RDWR);
  watcher_.cancel();
}

void CoSocket::shutdownRead() {
  if (fd_ >= 0) ::shutdown(fd_, SHUT_RD);
  watcher_.cancelRead();
}

Status CoSocket::connectTo(const Endpoint& endpoint, int timeout_ms) {
  sockaddr_in addr;
  if (!endpoint.toSockAddr(&addr)) {
    return Status::InvalidArgument("invalid endpoint");
  }
  int ret = ::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
  if (ret == 0) {
    return Status::Ok();
  }
  if (errno != EINPROGRESS && errno != EAGAIN && errno != EINTR) {
    return Status::IoError(std::strerror(errno));
  }
  do {
    ret = watcher_.waitWrite(fd_, timeout_ms);
  } while (ret < 0 && errno == EINTR);
  if (ret <= 0) {
    return Status::IoError("connect timeout");
  }
  int err = 0;
  socklen_t len = sizeof(err);
  if (getsockopt(fd_, SOL_SOCKET, SO_ERROR, &err, &len) != 0 || err != 0) {
    return Status::IoError("connect failed");
  }
  return Status::Ok();
}

Status CoSocket::readSome(IoBuffer* out, int timeout_ms, bool wait_first, bool* filled,
                          bool* timed_out) {
  if (filled) *filled = false;
  if (timed_out) *timed_out = false;
  bool should_wait = wait_first;
  for (;;) {
    if (should_wait) {
      const int ret = watcher_.waitRead(fd_, timeout_ms);
      if (ret < 0 && errno == EINTR) continue;
      if (ret <= 0) {
        if (timed_out) *timed_out = (ret == 0);
        return Status::IoError("read timeout");
      }
    }
    std::size_t writable = 0;
    char* dst = out->reserveWritable(&writable);
    ssize_t n;
    do {
      n = RawRead(fd_, dst, writable);
    } while (n < 0 && errno == EINTR);
    if (n > 0) {
      out->commitWrite(static_cast<std::size_t>(n));
      if (filled) *filled = (static_cast<std::size_t>(n) == writable);
      return Status::Ok();
    }
    if (n == 0) {
      return Status::Closed("peer closed");
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      should_wait = true;
      continue;
    }
    return Status::IoError(std::strerror(errno));
  }
}

Status CoSocket::writeAll(const BufferChain& chain, int timeout_ms) {
  return writeRemaining(chain, 0, timeout_ms);
}

Status CoSocket::tryWrite(const BufferChain* const* chains, std::size_t count,
                          std::size_t* written) {
  iovec vec[kWriteVectors];
  int used = 0;
  for (std::size_t i = 0; i < count && used < kWriteVectors; ++i)
    used += AppendVectors(vec + used, kWriteVectors - used, *chains[i], 0, 0);
  return WriteOnce(fd_, vec, used, written);
}

Status CoSocket::writeRemaining(const BufferChain& chain, std::size_t offset, int timeout_ms) {
  const std::size_t total = chain.sliceCount();
  std::size_t index = 0;
  const bool has_deadline = timeout_ms > 0;
  const auto deadline =
      has_deadline ? std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms)
                   : std::chrono::steady_clock::time_point{};
  while (index < total) {
    const std::size_t slice_size = chain.sliceAt(index).size();
    if (offset >= slice_size) {
      offset -= slice_size;
      ++index;
      continue;
    }
    iovec vec[kWriteVectors];
    int count = AppendVectors(vec, kWriteVectors, chain, index, offset);
    std::size_t n;
    Status st = WriteOnce(fd_, vec, count, &n);
    if (!st.ok()) return st;
    if (n > 0) {
      offset += n;
      continue;
    }
    int wait_ms = timeout_ms;
    if (has_deadline) {
      const auto remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                    deadline - std::chrono::steady_clock::now())
                                    .count();
      if (remaining_ms <= 0) return Status::IoError("write timeout");
      wait_ms = static_cast<int>(remaining_ms);
    }
    const int ret = watcher_.waitWrite(fd_, wait_ms);
    if (ret < 0 && errno == EINTR) continue;
    if (ret <= 0) return Status::IoError("write timeout");
  }
  return Status::Ok();
}

}  // namespace redis_proxy
