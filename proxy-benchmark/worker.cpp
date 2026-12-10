#include "worker.h"

#include <algorithm>
#include <cerrno>
#include <poll.h>
#include <stdexcept>

#ifdef __APPLE__
#include <sys/event.h>
#include <system_error>
#include <unistd.h>
#else
#include "co_routine.h"
#include "conn_util/fd_notifier.h"
#endif

namespace benchmark {

using namespace std::chrono_literals;

class Worker::WorkerPoll {
public:
#ifdef __APPLE__
  explicit WorkerPoll(std::size_t count)
      : fds_(count, pollfd{-1, 0, 0}), ready_(count), queue_(::kqueue()) {
    if (queue_ < 0) throw std::system_error(errno, std::generic_category(), "kqueue");
  }
  ~WorkerPoll() { ::close(queue_); }
#else
  explicit WorkerPoll(std::size_t count) : fds_(count + 1) {
    if (!control_.valid()) throw std::runtime_error("cannot create worker control notifier");
    fds_.back() = {control_.readFd(), POLLIN, 0};
  }
#endif
  WorkerPoll(const WorkerPoll&) = delete;
  WorkerPoll& operator=(const WorkerPoll&) = delete;

  // Only the control thread calls this, once per stage transition.
  void wake() {
#ifdef __APPLE__
    struct kevent event{};
    EV_SET(&event, 0, EVFILT_USER, EV_ADD | EV_CLEAR, NOTE_TRIGGER, 0, nullptr);
    while (::kevent(queue_, &event, 1, nullptr, 0, nullptr) < 0 && errno == EINTR) {}
#else
    control_.notify();
#endif
  }

  void set(std::size_t index, int fd, short events) {
    auto& slot = fds_[index];
#ifdef __APPLE__
    if (fd >= 0) {
      const bool fresh = fd != slot.fd;
      if (fresh) change(fd, EVFILT_READ, EV_ADD, &slot);
      const bool was_writable = !fresh && (slot.events & POLLOUT);
      const bool want_writable = events & POLLOUT;
      if (want_writable != was_writable) {
        change(fd, EVFILT_WRITE, want_writable ? EV_ADD | EV_ENABLE : EV_DISABLE, &slot);
      }
    }
#endif
    slot = {fd, events, 0};
  }

  short revents(std::size_t index) const { return fds_[index].revents; }

  int wait(Clock::duration delay) {
    delay = std::max(delay, Clock::duration::zero());
#ifdef __APPLE__
    // This thread runs only the socket worker. Changes are idempotent on EINTR.
    const auto ns = std::chrono::ceil<std::chrono::nanoseconds>(delay).count();
    const timespec timeout{static_cast<time_t>(ns / 1000000000), static_cast<long>(ns % 1000000000)};
    int n;
    do {
      n = ::kevent(queue_, changes_.data(), static_cast<int>(changes_.size()),
                   ready_.data(), static_cast<int>(ready_.size()), &timeout);
    } while (n < 0 && errno == EINTR);
    changes_.clear();
    for (int i = 0; i < n; ++i) {
      const auto& event = ready_[i];
      if (event.flags & EV_ERROR)
        throw std::system_error(static_cast<int>(event.data), std::generic_category(), "kevent");
      if (event.filter == EVFILT_USER) continue;
      auto& slot = *static_cast<pollfd*>(event.udata);
      if (event.filter == EVFILT_READ) slot.revents |= POLLIN;
      if (event.flags & EV_EOF) slot.revents |= POLLHUP;
      else if (event.filter == EVFILT_WRITE) slot.revents |= POLLOUT;
    }
    return n;
#else
    const int n = co::co_poll(fds_.data(), static_cast<nfds_t>(fds_.size()),
                              static_cast<int>(std::chrono::ceil<std::chrono::milliseconds>(delay).count()));
    if (n > 0 && fds_.back().revents) control_.drain();
    return n;
#endif
  }

private:
  // The addresses supplied as kevent udata stay valid throughout the run.
  std::vector<pollfd> fds_;
#ifdef __APPLE__
  std::vector<struct kevent> changes_, ready_;
  int queue_;

  void change(int fd, short filter, unsigned short flags, pollfd* slot) {
    struct kevent event{};
    EV_SET(&event, fd, filter, flags, 0, 0, slot);
    changes_.push_back(event);
  }
#else
  conn_util::FdNotifier control_;
#endif
};

Time RunState::cutoff() {
  if (!interrupt_.load()) return deadline;
  // The first observer fixes the cutoff even if the reporter is blocked in stdout.
  Time expected = Time::max();
  const Time stop = std::min(Clock::now(), deadline);
  if (interrupted_at_.compare_exchange_strong(expected, stop)) return stop;
  return expected;
}

Worker::Worker(const Options& options, const Workload& workload, std::size_t index,
               RunState& run, Reports& reports)
    : run_(run), stats_(reports), single_pass_set_(options.command == Command::Set) {
  if (single_pass_set_) {
    const auto share = options.key_count / options.threads;
    const auto extra = options.key_count % options.threads;
    next_set_key_ = index * share + std::min(index, extra);
    set_end_ = next_set_key_ + share + (index < extra);
  } else if (options.command == Command::Get && options.key_count > 1) {
    std::random_device entropy;
    std::seed_seq seed{entropy(), entropy(), static_cast<unsigned>(index)};
    get_rng_.seed(seed);
  }
  const auto clients = options.clients / options.threads + (index < options.clients % options.threads);
  for (std::size_t i = 0; i < clients; ++i) {
    connections_.push_back(std::make_unique<Connection>(options, workload));
  }
  poll_ = std::make_unique<WorkerPoll>(clients);
}

void Worker::wake() { poll_->wake(); }

void Worker::launch() {
  thread_ = std::thread([this] {
    try {
#ifdef __APPLE__
      run();
#else
      bool done = false;
      auto* task = co::co_create([&] {
        try {
          run();
        } catch (const std::exception& e) {
          error_ = e.what();
          failed_.store(true);
        }
        done = true;
      });
      if (!task) throw std::runtime_error("cannot create worker coroutine");
      co::co_resume(task);
      if (!done) {
        co::co_eventloop([](void* p) { return *static_cast<bool*>(p) ? -1 : 0; }, &done);
      }
      if (!done) throw std::runtime_error("worker event loop stopped");
      co::co_free(task);
#endif
    } catch (const std::exception& e) {
      error_ = e.what();
      failed_.store(true);
    }
  });
}

Worker::~Worker() { join(); }
void Worker::join() { if (thread_.joinable()) thread_.join(); }

void Worker::claim(Time through, Count capacity) {
  if (single_pass_set_) capacity = std::min<Count>(capacity, set_end_ - next_set_key_);
  if (!capacity) return;
  const Grant grant = run_.bucket->acquire(through, capacity);
  if (single_pass_set_ && grant.available) run_.unreserved_set.fetch_sub(grant.available);
  if (grant.dropped) stats_.drop(Clock::now(), grant.dropped);
  if (!grant.available) return;
  Count started = 0;
  const auto now = Clock::now();
  if (now - through < TokenBucket::burstWindow) started = dispatch(grant.available);
  if (started < grant.available) stats_.drop(Clock::now(), grant.available - started);
  if (single_pass_set_) {
    next_set_key_ += started;
    if (started < grant.available) run_.unreserved_set.fetch_add(grant.available - started);
  }
}

Count Worker::dispatch(Count permits) {
  // Rotate the first connection each time. A partial write only owns the
  // permits whose frames actually started; offer the remainder to other fds.
  Count started = 0;
  for (std::size_t i = 0; started < permits && i < connections_.size(); ++i) {
    auto& conn = *connections_[cursor_];
    cursor_ = (cursor_ + 1) % connections_.size();
    auto n = std::min<Count>(permits - started, conn.capacity());
    if (n) started += conn.send(n, next_set_key_ + started, get_rng_, stats_, frame_heads_);
  }
  return started;
}

void Worker::run() {
  auto& poll = *poll_;
  bool started = false, admission_closed = false;
  for (;;) {
    Stage stage = run_.stage.load();
    if (stage == Stage::Abort) return;
    if (stage == Stage::Finish) {
      stats_.close(run_.finish);
      return;
    }
    if (!started && stage != Stage::Prepare) {
      stats_.start(run_.start);
      started = true;
    }
    Time now = Clock::now();
    if (started) stats_.advance(now);
    const bool allow_connect = stage != Stage::Drain && !admission_closed;
    Count free = 0;
    for (std::size_t i = 0; i < connections_.size(); ++i) {
      auto& conn = *connections_[i];
      // close() removes kqueue filters. A reconnect in tick() can reuse that fd number.
      if (conn.fd() < 0) poll.set(i, -1, 0);
      conn.tick(now, allow_connect, stats_);
      free += conn.capacity();
    }

    if (started && !admission_closed) {
      now = Clock::now();
      const auto cutoff = run_.cutoff();
      const bool interrupted = cutoff < run_.deadline;
      claim(interrupted ? cutoff : std::min(now, cutoff), free);
      admission_closed = interrupted || stage == Stage::Drain || now >= cutoff ||
                         (single_pass_set_ && next_set_key_ == set_end_);
    }

    Time wake_at = started ? stats_.nextBoundary() : now + 1s;
    bool idle = false;
    bool connected = true;
    bool empty = true;
    for (std::size_t i = 0; i < connections_.size(); ++i) {
      auto& conn = *connections_[i];
      idle |= conn.capacity() != 0;
      connected = connected && conn.ready();
      empty = empty && conn.outstanding() == 0;
      wake_at = std::min(wake_at, conn.nextCheck(allow_connect));
      poll.set(i, conn.fd(), conn.events());
    }
    if (started && !admission_closed) {
      wake_at = std::min(wake_at, run_.deadline);
      if (idle) wake_at = std::min(wake_at, run_.bucket->nextArrival());
    }
    if (stage == Stage::Prepare) ready_.store(connected);
    if (admission_closed && empty) drained_.store(true);

    int n = poll.wait(wake_at - Clock::now());
    if (n < 0 && errno != EINTR) throw std::runtime_error("worker socket poll failed");
    if (n <= 0) continue;
    for (std::size_t i = 0; i < connections_.size(); ++i) {
      if (auto events = poll.revents(i)) connections_[i]->onEvents(events, stats_);
    }
  }
}

}  // namespace benchmark
