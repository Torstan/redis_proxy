#pragma once

#include <poll.h>

#include <cstddef>
#include <cstdint>
#include <vector>

#ifdef __APPLE__
#include <sys/event.h>
#else
#include "conn_util/fd_notifier.h"
#endif

#include "metrics.h"

namespace benchmark {

// Per-worker socket readiness multiplexer (macOS kevent64 / POSIX poll).
// Owned by a single worker thread; wake() is the only cross-thread call.
class PollSet {
 public:
  class Slot {
   public:
    Slot(PollSet* owner, std::size_t index) noexcept : owner_(owner), index_(index) {}

    void update(int fd, short events) { owner_->set(index_, fd, events); }
    void detach() noexcept { owner_->detach(index_); }

   private:
    PollSet* owner_;
    std::size_t index_;
  };

  explicit PollSet(std::size_t count);
  ~PollSet();
  PollSet(const PollSet&) = delete;
  PollSet& operator=(const PollSet&) = delete;

  Slot slot(std::size_t index) noexcept { return Slot(this, index); }

  // Safe to call from the control thread on stage transitions.
  void wake();
  void set(std::size_t index, int fd, short events);
  // Must be called before ::close(fd) so pending kqueue changes are dropped and
  // future fd-number reuse is always registered fresh.
  void detach(std::size_t index) noexcept;

  int wait(Clock::duration delay);
  const std::vector<std::size_t>& readyIndices() const noexcept { return ready_indices_; }
  short takeRevents(std::size_t index) noexcept;

 private:
  std::vector<pollfd> fds_;
  std::vector<std::size_t> ready_indices_;
#ifdef __APPLE__
  std::vector<struct kevent64_s> changes_;
  std::vector<struct kevent64_s> ready_;
  int queue_ = -1;

  void change(int fd, std::int16_t filter, std::uint16_t flags, std::uint64_t udata);
#else
  conn_util::FdNotifier control_;
#endif
};

}  // namespace benchmark
