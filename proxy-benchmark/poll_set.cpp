#include "poll_set.h"

#include <algorithm>
#include <cerrno>
#include <limits>
#include <stdexcept>
#include <utility>

#ifdef __APPLE__
#include <unistd.h>

#include <ctime>
#include <system_error>
#endif

namespace benchmark {
namespace {

#ifdef __APPLE__
bool hasPollFlag(short flags, int mask) noexcept {
  return (static_cast<unsigned>(flags) & static_cast<unsigned>(mask)) != 0;
}

void addPollFlag(short& flags, int mask) noexcept {
  flags = static_cast<short>(static_cast<unsigned>(flags) | static_cast<unsigned>(mask));
}
#endif

}  // namespace

#ifdef __APPLE__
PollSet::PollSet(std::size_t count)
    : fds_(count, pollfd{-1, 0, 0}), ready_(count), queue_(::kqueue()) {
  if (queue_ < 0) throw std::system_error(errno, std::generic_category(), "kqueue");
  ready_indices_.reserve(count);
}

PollSet::~PollSet() {
  if (queue_ >= 0) ::close(queue_);
}
#else
PollSet::PollSet(std::size_t count) : fds_(count + 1, pollfd{-1, 0, 0}) {
  if (!control_.valid()) throw std::runtime_error("cannot create worker control notifier");
  fds_.back() = {control_.readFd(), POLLIN, 0};
  ready_indices_.reserve(count);
}

PollSet::~PollSet() = default;
#endif

void PollSet::wake() {
#ifdef __APPLE__
  struct kevent64_s event{};
  event.ident = 0;
  event.filter = EVFILT_USER;
  event.flags = EV_ADD | EV_CLEAR;
  event.fflags = NOTE_TRIGGER;
  while (::kevent64(queue_, &event, 1, nullptr, 0, KEVENT_FLAG_IMMEDIATE, nullptr) < 0 &&
         errno == EINTR) {
  }
#else
  (void)control_.notify();
#endif
}

void PollSet::detach(std::size_t index) noexcept {
  auto& slot = fds_[index];
  if (slot.fd < 0) return;
#ifdef __APPLE__
  if (!changes_.empty()) {
    const auto udata = static_cast<std::uint64_t>(index);
    changes_.erase(std::remove_if(changes_.begin(), changes_.end(),
                                  [udata](const struct kevent64_s& k) { return k.udata == udata; }),
                   changes_.end());
  }
#endif
  slot = {-1, 0, 0};
}

void PollSet::set(std::size_t index, int fd, short events) {
  if (fd < 0) {
    detach(index);
    return;
  }
  auto& slot = fds_[index];
  if (fd == slot.fd && events == slot.events) return;
#ifdef __APPLE__
  if (fd != slot.fd && slot.fd >= 0) detach(index);
  const auto udata = static_cast<std::uint64_t>(index);
  const bool fresh = fd != slot.fd;
  if (fresh) change(fd, EVFILT_READ, EV_ADD, udata);
  const bool was_writable = !fresh && hasPollFlag(slot.events, POLLOUT);
  const bool want_writable = hasPollFlag(events, POLLOUT);
  if (want_writable != was_writable) {
    change(fd, EVFILT_WRITE, want_writable ? EV_ADD | EV_ENABLE : EV_DISABLE, udata);
  }
#endif
  slot = {fd, events, 0};
}

short PollSet::takeRevents(std::size_t index) noexcept {
  return std::exchange(fds_[index].revents, 0);
}

int PollSet::wait(Clock::duration delay) {
  ready_indices_.clear();
  delay = std::max(delay, Clock::duration::zero());
#ifdef __APPLE__
  // On macOS XNU, kevent() with a zero timespec triggers an involuntary context
  // switch (~13.4 us). kevent64(..., KEVENT_FLAG_IMMEDIATE, nullptr) polls in ~140 ns.
  const bool immediate = (delay == Clock::duration::zero());
  timespec timeout{};
  if (!immediate) {
    const auto ns = std::chrono::ceil<std::chrono::nanoseconds>(delay).count();
    timeout = {static_cast<time_t>(ns / 1000000000), static_cast<long>(ns % 1000000000)};
  }
  int n;
  do {
    n = ::kevent64(queue_, changes_.empty() ? nullptr : changes_.data(),
                   static_cast<int>(changes_.size()), ready_.data(),
                   static_cast<int>(ready_.size()), immediate ? KEVENT_FLAG_IMMEDIATE : 0U,
                   immediate ? nullptr : &timeout);
  } while (n < 0 && errno == EINTR);
  if (n >= 0) changes_.clear();
  for (int i = 0; i < n; ++i) {
    const auto& event = ready_[i];
    if ((static_cast<unsigned>(event.flags) & static_cast<unsigned>(EV_ERROR)) != 0) {
      throw std::system_error(static_cast<int>(event.data), std::generic_category(), "kevent64");
    }
    if (event.filter == EVFILT_USER) continue;
    const auto idx = static_cast<std::size_t>(event.udata);
    auto& slot = fds_[idx];
    const bool first = slot.revents == 0;
    if (event.filter == EVFILT_READ) addPollFlag(slot.revents, POLLIN);
    if ((static_cast<unsigned>(event.flags) & static_cast<unsigned>(EV_EOF)) != 0) {
      addPollFlag(slot.revents, POLLHUP);
    } else if (event.filter == EVFILT_WRITE) {
      addPollFlag(slot.revents, POLLOUT);
    }
    if (first && slot.revents != 0) ready_indices_.push_back(idx);
  }
  return n;
#else
  int timeout_ms = 0;
  if (delay != Clock::duration::zero()) {
    const auto ms = std::chrono::ceil<std::chrono::milliseconds>(delay).count();
    timeout_ms = static_cast<int>(
        std::min<std::int64_t>(ms, static_cast<std::int64_t>(std::numeric_limits<int>::max())));
  }
  const int n = ::poll(fds_.data(), static_cast<nfds_t>(fds_.size()), timeout_ms);
  if (n > 0) {
    if (fds_.back().revents) {
      (void)control_.drain();
      fds_.back().revents = 0;
    }
    for (std::size_t i = 0; i + 1 < fds_.size(); ++i) {
      if (fds_[i].revents) ready_indices_.push_back(i);
    }
  }
  return n;
#endif
}

#ifdef __APPLE__
void PollSet::change(int fd, std::int16_t filter, std::uint16_t flags, std::uint64_t udata) {
  struct kevent64_s event{};
  event.ident = static_cast<std::uint64_t>(fd);
  event.filter = filter;
  event.flags = flags;
  event.udata = udata;
  changes_.push_back(event);
}
#endif

}  // namespace benchmark
