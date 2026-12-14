#include "redis_proxy/worker.h"

#include <poll.h>

#include <algorithm>
#include <ctime>
#include <memory>
#include <utility>

#include "co_routine.h"
#include "task.h"
#include "thread_worker.h"

namespace redis_proxy {

Worker::Worker(int id, const Config& config, CommandRules* rules)
    : id_(id),
      config_(config),
      rules_(rules),
      pool_(std::make_unique<BlockPool>(32 * 1024)),
      backend_pool_(std::make_unique<BackendPool>(config, pool_.get(),
#if defined(__APPLE__)
                                                  &tick_io_events_
#else
                                                  nullptr
#endif
                                                  )) {
}

Worker::~Worker() = default;

void Worker::start() {
  thread_ = std::thread([this]() { run(); });
}

void Worker::join() {
  if (thread_.joinable()) {
    thread_.join();
  }
}

bool Worker::valid() const { return fd_notifier_.valid(); }

int Worker::id() const { return id_; }

void Worker::dispatchFd(int fd) {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    pending_fds_.push_back(fd);
    has_pending_fds_.store(true, std::memory_order_release);
  }
  (void)fd_notifier_.notify();
}

void Worker::reapFds() {
  if (!has_pending_fds_.load(std::memory_order_acquire)) {
    return;
  }
  std::deque<int> fds;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    fds.swap(pending_fds_);
    has_pending_fds_.store(false, std::memory_order_release);
  }
  while (!fds.empty()) {
    int fd = fds.front();
    fds.pop_front();
    auto session =
        std::make_unique<ClientSession>(fd, config_, rules_, backend_pool_.get(), pool_.get(),
#if defined(__APPLE__)
                                        &tick_io_events_
#else
                                        nullptr
#endif
        );
    auto* ptr = session.get();
    sessions_.emplace(ptr, std::move(session));
    ptr->start([this](ClientSession* finished) {
      finished_sessions_.push_back(finished);
      (void)fd_notifier_.notify();
    });
  }
}

void Worker::reapSessions() {
  for (auto* session : finished_sessions_) sessions_.erase(session);
  finished_sessions_.clear();
}

#if defined(__APPLE__)
int Worker::onLoopTick(void* arg) {
  auto* self = static_cast<Worker*>(arg);
  co::ThreadWorker(self->id_).run_loop(false);
  self->maybeCoalesce();
  return 0;
}

void Worker::maybeCoalesce() {
  const uint32_t events = std::exchange(tick_io_events_, 0);
  if (config_.workers <= 1 || sessions_.size() < 4 || events == 0) {
    active_streak_ = 0;
    coalesce_us_ = 0;
    return;
  }
  const uint32_t target_batch = std::min<uint32_t>(static_cast<uint32_t>(sessions_.size()), 24);
  if (active_streak_ < 2) {
    ++active_streak_;
    return;
  }
  constexpr uint32_t kMinCoalesceUs = 50;
  constexpr uint32_t kMaxCoalesceUs = 125;
  constexpr uint32_t kStepUs = 25;
  if (events >= target_batch) {
    coalesce_us_ = coalesce_us_ > kStepUs ? coalesce_us_ - kStepUs : 0;
  } else if (events * 2 < target_batch) {
    if (coalesce_us_ < kMinCoalesceUs) {
      coalesce_us_ = kMinCoalesceUs;
    } else if (coalesce_us_ < kMaxCoalesceUs) {
      coalesce_us_ = std::min(kMaxCoalesceUs, coalesce_us_ + kStepUs);
    }
  }
  if (coalesce_us_ > 0) {
    struct timespec ts{0, static_cast<long>(coalesce_us_) * 1000L};
    ::nanosleep(&ts, nullptr);
  }
}
#endif

void Worker::run() {
  if (!fd_notifier_.valid()) return;
  backend_pool_->start();
  co::schedule(co::make_task([this]() {
    co::FdWatcher notifier_watcher;
    while (true) {
      reapFds();
      reapSessions();
      const int ret = notifier_watcher.waitRead(fd_notifier_.readFd(), -1);
      if (ret > 0) {
        (void)fd_notifier_.drain();
      }
    }
  }));
  co::ThreadWorker loop(id_);
#if defined(__APPLE__)
  loop.run_loop(false);
  co::co_eventloop(&Worker::onLoopTick, this);
#else
  loop.run_loop();
#endif
}

}  // namespace redis_proxy
