#pragma once

#include "co_routine.h"
#include "conn_util/endpoint.h"
#include "redis_proxy/buffer.h"
#include "redis_proxy/status.h"

namespace redis_proxy {

using Endpoint = conn_util::Endpoint;

class CoSocket {
 public:
  explicit CoSocket(int fd = -1);
  ~CoSocket();

  CoSocket(const CoSocket&) = delete;
  CoSocket& operator=(const CoSocket&) = delete;
  CoSocket(CoSocket&& other) noexcept;
  CoSocket& operator=(CoSocket&& other) noexcept;

  int fd() const { return fd_; }
  int release();
  void reset(int fd);
  void close();
  // Interrupt outstanding I/O without recycling the descriptor underneath it.
  void shutdown();
  void shutdownRead();

  Status connectTo(const Endpoint& endpoint, int timeout_ms);
  Status readSome(IoBuffer* out, int timeout_ms, bool wait_first = false, bool* filled = nullptr,
                  bool* timed_out = nullptr);
  Status writeAll(const BufferChain& chain, int timeout_ms);
  Status writeRemaining(const BufferChain& chain, std::size_t written, int timeout_ms);
  // Requires a nonblocking fd. A single writev never yields to another coroutine.
  // A full send buffer reports zero bytes written.
  Status tryWrite(const BufferChain* const* chains, std::size_t count, std::size_t* written);

 private:
  int fd_ = -1;
  co::FdWatcher watcher_;
};

}  // namespace redis_proxy
