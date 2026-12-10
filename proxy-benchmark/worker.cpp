#include "worker.h"

#include <algorithm>
#include <cerrno>
#include <ctime>
#include <poll.h>
#include <stdexcept>
#include <utility>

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
    ready_indices_.reserve(count);
  }
  ~WorkerPoll() { ::close(queue_); }
#else
  explicit WorkerPoll(std::size_t count) : fds_(count + 1) {
    if (!control_.valid()) throw std::runtime_error("cannot create worker control notifier");
    fds_.back() = {control_.readFd(), POLLIN, 0};
    ready_indices_.reserve(count);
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
    if (fd == slot.fd && events == slot.events) return;
#ifdef __APPLE__
    void* udata = reinterpret_cast<void*>(index);
    if (fd != slot.fd && slot.fd >= 0 && !changes_.empty()) {
      changes_.erase(
          std::remove_if(changes_.begin(), changes_.end(),
                         [udata](const struct kevent& k) { return k.udata == udata; }),
          changes_.end());
    }
    if (fd >= 0) {
      const bool fresh = fd != slot.fd;
      if (fresh) change(fd, EVFILT_READ, EV_ADD, udata);
      const bool was_writable = !fresh && (slot.events & POLLOUT);
      const bool want_writable = events & POLLOUT;
      if (want_writable != was_writable) {
        change(fd, EVFILT_WRITE, want_writable ? EV_ADD | EV_ENABLE : EV_DISABLE, udata);
      }
    }
#endif
    slot = {fd, events, 0};
  }

  const std::vector<std::size_t>& readyIndices() const { return ready_indices_; }
  short takeRevents(std::size_t index) { return std::exchange(fds_[index].revents, 0); }

  int wait(Clock::duration delay) {
    ready_indices_.clear();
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
    if (n >= 0) changes_.clear();
    for (int i = 0; i < n; ++i) {
      const auto& event = ready_[i];
      if (event.flags & EV_ERROR)
        throw std::system_error(static_cast<int>(event.data), std::generic_category(), "kevent");
      if (event.filter == EVFILT_USER) continue;
      const auto idx = reinterpret_cast<std::size_t>(event.udata);
      auto& slot = fds_[idx];
      const bool first = slot.revents == 0;
      if (event.filter == EVFILT_READ) slot.revents |= POLLIN;
      if (event.flags & EV_EOF) slot.revents |= POLLHUP;
      else if (event.filter == EVFILT_WRITE) slot.revents |= POLLOUT;
      if (first && slot.revents != 0) ready_indices_.push_back(idx);
    }
    return n;
#else
    const int n = co::co_poll(fds_.data(), static_cast<nfds_t>(fds_.size()),
                              static_cast<int>(std::chrono::ceil<std::chrono::milliseconds>(delay).count()));
    if (n > 0) {
      if (fds_.back().revents) {
        control_.drain();
        fds_.back().revents = 0;
      }
      for (std::size_t i = 0; i + 1 < fds_.size(); ++i) {
        if (fds_[i].revents) ready_indices_.push_back(i);
      }
    }
    return n;
#endif
  }

private:
  std::vector<pollfd> fds_;
  std::vector<std::size_t> ready_indices_;
#ifdef __APPLE__
  std::vector<struct kevent> changes_, ready_;
  int queue_;

  void change(int fd, short filter, unsigned short flags, void* udata) {
    struct kevent event{};
    EV_SET(&event, fd, filter, flags, 0, 0, udata);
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
    : run_(run), stats_(reports),
      pipeline_len_(options.pipeline_len),
      timeout_(options.timeout_ms),
      single_pass_set_(options.command == Command::Set)
#ifdef __APPLE__
      , multi_threaded_(options.threads > 1)
#endif
{
  if (single_pass_set_) {
    const auto share = options.key_count / options.threads;
    const auto extra = options.key_count % options.threads;
    next_set_key_ = index * share + std::min(index, extra);
    set_end_ = next_set_key_ + share + (index < extra);
  } else if ((options.command == Command::Get && options.key_count > 1) ||
             options.command == Command::Custom) {
    std::random_device entropy;
    std::seed_seq seed{entropy(), entropy(), static_cast<unsigned>(index)};
    get_rng_.seed(seed);
  }
  const auto clients = options.clients / options.threads + (index < options.clients % options.threads);
  connections_.reserve(clients);
  for (std::size_t i = 0; i < clients; ++i) {
    connections_.push_back(std::make_unique<Connection>(options, workload));
  }
  idle_ring_.resize(clients);
  in_idle_.assign(clients, 0);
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

void Worker::markIdle(std::size_t index) {
  if (in_idle_[index]) return;
  in_idle_[index] = 1;
  idle_ring_[idle_tail_] = index;
  if (++idle_tail_ == idle_ring_.size()) idle_tail_ = 0;
  ++idle_count_;
}

std::size_t Worker::popIdle() {
  const std::size_t index = idle_ring_[idle_head_];
  if (++idle_head_ == idle_ring_.size()) idle_head_ = 0;
  --idle_count_;
  in_idle_[index] = 0;
  return index;
}

void Worker::claim(Time through, Count capacity, Time now) {
  if (single_pass_set_) capacity = std::min<Count>(capacity, set_end_ - next_set_key_);
  if (!capacity) return;
  const Grant grant = run_.bucket->acquire(through, capacity);
  if (single_pass_set_ && grant.available) run_.unreserved_set.fetch_sub(grant.available);
  if (grant.dropped) stats_.drop(now, grant.dropped);
  if (!grant.available) return;
  Count started = 0;
  const auto send_now = Clock::now();
  if (send_now - through < TokenBucket::burstWindow) started = dispatch(grant.available, send_now);
  if (started < grant.available) stats_.drop(send_now, grant.available - started);
  if (single_pass_set_) {
    next_set_key_ += started;
    if (started < grant.available) run_.unreserved_set.fetch_add(grant.available - started);
  }
}

Count Worker::dispatch(Count permits, Time send_now) {
  Count started = 0;
  std::size_t remaining = idle_count_;
  while (started < permits && remaining-- > 0) {
    const std::size_t idx = popIdle();
    auto& conn = *connections_[idx];
    const auto n = std::min<Count>(permits - started, conn.capacity());
    if (!n) continue;
    const int prev_fd = conn.fd();
    const short prev_ev = conn.events();
    const auto sent = conn.send(n, next_set_key_ + started, send_now, get_rng_, stats_, frame_heads_);
    started += sent;
    if (sent > 0 && earliest_check_ == Time::max()) {
      earliest_check_ = send_now + timeout_;
    }
    if (conn.fd() != prev_fd || conn.events() != prev_ev) {
      poll_->set(idx, conn.fd(), conn.events());
      need_full_scan_ = true;
    }
    if (conn.capacity() > 0) markIdle(idx);
  }
  return started;
}

void Worker::run() {
  auto& poll = *poll_;
  bool started = false, admission_closed = false;
  bool have_now = false;
  Time now{};
  for (;;) {
    Stage stage = run_.stage.load(std::memory_order_acquire);
    if (stage == Stage::Abort) return;
    if (stage == Stage::Finish) {
      stats_.close(run_.finish);
      return;
    }
    if (!started && stage != Stage::Prepare) {
      stats_.start(run_.start);
      started = true;
      need_full_scan_ = true;
    }
    if (!have_now) now = Clock::now();
    have_now = false;
    if (started) stats_.advance(now);

    const bool allow_connect = stage != Stage::Drain && !admission_closed;
    const bool do_scan = need_full_scan_ || stage != Stage::Measure ||
                         admission_closed || now >= earliest_check_;
    if (do_scan) {
      idle_head_ = idle_tail_ = idle_count_ = 0;
      std::fill(in_idle_.begin(), in_idle_.end(), 0);
      for (std::size_t i = 0; i < connections_.size(); ++i) {
        auto& conn = *connections_[i];
        // close() removes kqueue filters. A reconnect in tick() can reuse that fd number.
        if (conn.fd() < 0) poll.set(i, -1, 0);
        conn.tick(now, allow_connect, stats_);
        if (conn.capacity() > 0) markIdle(i);
      }
    }

    if (started && !admission_closed) {
      const auto cutoff = run_.cutoff();
      const bool interrupted = cutoff < run_.deadline;
      const Count free = static_cast<Count>(idle_count_) * pipeline_len_;
      if (free > 0) {
        claim(interrupted ? cutoff : std::min(now, cutoff), free, now);
      }
      admission_closed = interrupted || stage == Stage::Drain || now >= cutoff ||
                         (single_pass_set_ && next_set_key_ == set_end_);
      if (admission_closed) need_full_scan_ = true;
    }

    if (do_scan || need_full_scan_ || stage != Stage::Measure || admission_closed) {
      earliest_check_ = Time::max();
      bool connected = true;
      bool empty = true;
      for (std::size_t i = 0; i < connections_.size(); ++i) {
        auto& conn = *connections_[i];
        connected = connected && conn.ready();
        empty = empty && conn.outstanding() == 0;
        earliest_check_ = std::min(earliest_check_, conn.nextCheck(allow_connect));
        poll.set(i, conn.fd(), conn.events());
      }
      if (stage == Stage::Prepare) ready_.store(connected, std::memory_order_release);
      if (admission_closed && empty) drained_.store(true, std::memory_order_release);
      need_full_scan_ = (stage != Stage::Measure || admission_closed || !connected);
    }

    Time wake_at = std::min(started ? stats_.nextBoundary() : now + 1s, earliest_check_);
    if (started && !admission_closed) {
      wake_at = std::min(wake_at, run_.deadline);
      if (idle_count_ > 0) wake_at = std::min(wake_at, run_.bucket->nextArrival());
    }

    Time wait_now = (idle_count_ > 0 || do_scan) ? Clock::now() : now;
#ifdef __APPLE__
    if (multi_threaded_ && connections_.size() >= 4 &&
        stage == Stage::Measure && !admission_closed &&
        idle_count_ == 0 && last_ready_count_ > 0 &&
        run_.cutoff() == run_.deadline) {
      const std::size_t target_batch =
          std::min<std::size_t>(connections_.size() * 3 / 4, 32);
      if (active_streak_ < 2) {
        ++active_streak_;
      } else {
        constexpr std::uint32_t kMinCoalesceUs = 50;
        constexpr std::uint32_t kMaxCoalesceUs = 100;
        constexpr std::uint32_t kStepUs = 25;
        if (last_ready_count_ >= target_batch) {
          coalesce_us_ = coalesce_us_ > kStepUs ? coalesce_us_ - kStepUs : 0;
        } else if (last_ready_count_ * 2 < target_batch) {
          if (coalesce_us_ < kMinCoalesceUs) {
            coalesce_us_ = kMinCoalesceUs;
          } else if (coalesce_us_ < kMaxCoalesceUs) {
            coalesce_us_ = std::min(kMaxCoalesceUs, coalesce_us_ + kStepUs);
          }
        }
        if (coalesce_us_ > 0 && wake_at > wait_now) {
          const auto budget_ns =
              std::chrono::duration_cast<std::chrono::nanoseconds>(wake_at - wait_now).count();
          const auto sleep_ns = std::min<std::int64_t>(
              static_cast<std::int64_t>(coalesce_us_) * 1000, budget_ns);
          if (sleep_ns > 0) {
            struct timespec ts{0, static_cast<long>(sleep_ns)};
            ::nanosleep(&ts, nullptr);
            wait_now = Clock::now();
          }
        }
      }
    } else {
      active_streak_ = 0;
      coalesce_us_ = 0;
    }
#endif
    int n = poll.wait(wake_at - wait_now);
    if (n < 0 && errno != EINTR) throw std::runtime_error("worker socket poll failed");
    if (n <= 0) {
#ifdef __APPLE__
      last_ready_count_ = 0;
#endif
      continue;
    }
    now = Clock::now();
    have_now = true;
#ifdef __APPLE__
    last_ready_count_ = poll.readyIndices().size();
#endif
    for (std::size_t idx : poll.readyIndices()) {
      const short events = poll.takeRevents(idx);
      if (!events) continue;
      auto& conn = *connections_[idx];
      const int prev_fd = conn.fd();
      const short prev_ev = conn.events();
      conn.onEvents(events, now, stats_);
      if (conn.fd() != prev_fd || conn.events() != prev_ev) {
        poll.set(idx, conn.fd(), conn.events());
        need_full_scan_ = true;
      }
      if (conn.capacity() > 0) markIdle(idx);
    }
  }
}

}  // namespace benchmark
