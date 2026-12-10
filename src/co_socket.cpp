#include "redis_proxy/co_socket.h"

#include "co_routine.h"

#include <cerrno>
#include <cstring>

#include <poll.h>
#include <sys/socket.h>
#include <sys/uio.h>
#include <unistd.h>

namespace redis_proxy {
namespace {

constexpr int kWriteVectors = 64;

int AppendVectors(iovec* out, int room, const BufferChain& chain,
                  std::size_t index, std::size_t offset) {
  const auto& slices = chain.slices();
  int used = 0;
  for (; index < slices.size() && used < room; ++index) {
    const auto& slice = slices[index];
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
  do {
    n = ::writev(fd, vec, count);
  } while (n < 0 && errno == EINTR);
  if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return Status::Ok();
  if (n <= 0) return Status::IoError(n == 0 ? "zero write" : std::strerror(errno));
  *written = static_cast<std::size_t>(n);
  return Status::Ok();
}

}  // namespace

CoSocket::CoSocket(int fd) : fd_(fd) {}

CoSocket::~CoSocket() { close(); }

CoSocket::CoSocket(CoSocket&& other) noexcept : fd_(other.release()) {}

CoSocket& CoSocket::operator=(CoSocket&& other) noexcept {
  if (this != &other) {
    close();
    fd_ = other.release();
  }
  return *this;
}

int CoSocket::fd() const { return fd_; }

int CoSocket::release() {
  int fd = fd_;
  fd_ = -1;
  return fd;
}

void CoSocket::reset(int fd) {
  close();
  fd_ = fd;
}

void CoSocket::close() {
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
}

void CoSocket::shutdown() {
  if (fd_ >= 0) ::shutdown(fd_, SHUT_RDWR);
}

void CoSocket::shutdownRead() {
  if (fd_ >= 0) ::shutdown(fd_, SHUT_RD);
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
  pollfd pfd{fd_, POLLOUT | POLLERR | POLLHUP, 0};
  do {
    ret = co::co_poll(&pfd, 1, timeout_ms);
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

Status CoSocket::readSome(IoBuffer* out, int timeout_ms) {
  for (;;) {
    std::size_t writable = 0;
    char* dst = out->reserveWritable(&writable);
    ssize_t n;
    do {
      n = ::read(fd_, dst, writable);
    } while (n < 0 && errno == EINTR);
    if (n > 0) {
      out->commitWrite(static_cast<std::size_t>(n));
      return Status::Ok();
    }
    if (n == 0) {
      return Status::Closed("peer closed");
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      pollfd pfd{fd_, POLLIN | POLLERR | POLLHUP, 0};
      const int ret = co::co_poll(&pfd, 1, timeout_ms);
      if (ret < 0 && errno == EINTR) continue;
      if (ret <= 0) {
        return Status::IoError("read timeout");
      }
      continue;
    }
    return Status::IoError(std::strerror(errno));
  }
}

Status CoSocket::writeAll(const BufferChain& chain, int timeout_ms) {
  return writeRemaining(chain, 0, timeout_ms);
}

Status CoSocket::tryWrite(const BufferChain* const* chains, std::size_t count, std::size_t* written) {
  iovec vec[kWriteVectors];
  int used = 0;
  for (std::size_t i = 0; i < count && used < kWriteVectors; ++i)
    used += AppendVectors(vec + used, kWriteVectors - used, *chains[i], 0, 0);
  return WriteOnce(fd_, vec, used, written);
}

Status CoSocket::writeRemaining(const BufferChain& chain, std::size_t offset, int timeout_ms) {
  const auto& slices = chain.slices();
  std::size_t index = 0;
  while (index < slices.size()) {
    if (offset >= slices[index].size()) {
      offset -= slices[index++].size();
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
    pollfd pfd{fd_, POLLOUT | POLLERR | POLLHUP, 0};
    const int ret = co::co_poll(&pfd, 1, timeout_ms);
    if (ret < 0 && errno == EINTR) continue;
    if (ret <= 0) return Status::IoError("write timeout");
  }
  return Status::Ok();
}

}  // namespace redis_proxy
