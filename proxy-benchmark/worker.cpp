#include "worker.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <stdexcept>

#ifdef __APPLE__
#include <pthread/qos.h>
#endif

namespace benchmark {

using namespace std::chrono_literals;

namespace {

std::size_t clientsForWorker(const Options& options, std::size_t index) noexcept {
  return options.clients / options.threads + (index < options.clients % options.threads ? 1 : 0);
}

std::mt19937_64 makeWorkerRng(bool has_placeholders, std::size_t index) {
  if (!has_placeholders) {
    return std::mt19937_64(static_cast<std::uint64_t>(index));
  }
  std::random_device entropy;
  std::seed_seq seed{entropy(), entropy(), static_cast<unsigned>(index)};
  return std::mt19937_64(seed);
}

}  // namespace

Time RunState::cutoff() {
  if (!interrupt_.load()) return deadline;
  // The first observer fixes the cutoff even if the reporter is blocked in stdout.
  Time expected = Time::max();
  const Time stop = std::min(Clock::now(), deadline);
  if (interrupted_at_.compare_exchange_strong(expected, stop)) return stop;
  return expected;
}

Worker::Worker(const Options& options, const Workload& workload, std::size_t index, RunState& run,
               Reports& reports)
    : run_(run),
      stats_(reports),
      poll_(clientsForWorker(options, index)),
      frame_heads_(1),
      idle_ring_(clientsForWorker(options, index)),
      in_idle_(clientsForWorker(options, index), 0),
      rng_(makeWorkerRng(workload.hasPlaceholders(), index)),
      pipeline_len_(options.pipeline_len),
      pacer_(options.threads > 1, idle_ring_.size(), options.coalesce,
             std::chrono::microseconds(options.busy_poll_us)) {
  const std::size_t clients = idle_ring_.size();
  connections_.reserve(clients);
  for (std::size_t i = 0; i < clients; ++i) {
    connections_.push_back(std::make_unique<Connection>(options, workload, poll_.slot(i)));
  }
}

void Worker::wake() { poll_.wake(); }

void Worker::launch() {
  thread_ = std::thread([this] {
    try {
      run();
    } catch (const std::exception& e) {
      error_ = e.what();
      failed_.store(true);
    }
  });
}

Worker::~Worker() { join(); }
void Worker::join() {
  if (thread_.joinable()) thread_.join();
}

void Worker::markIdle(std::size_t index) noexcept {
  if (in_idle_[index]) return;
  in_idle_[index] = 1;
  idle_ring_[idle_tail_] = index;
  if (++idle_tail_ == idle_ring_.size()) idle_tail_ = 0;
  ++idle_count_;
}

std::size_t Worker::popIdle() noexcept {
  const std::size_t index = idle_ring_[idle_head_];
  if (++idle_head_ == idle_ring_.size()) idle_head_ = 0;
  --idle_count_;
  in_idle_[index] = 0;
  return index;
}

void Worker::claim(Time through, Count capacity, Time now) {
  if (!capacity || !run_.bucket.has_value()) return;
  const Grant grant = run_.bucket.value().acquire(through, capacity);
  if (grant.dropped) stats_.drop(now, grant.dropped);
  if (!grant.available) return;
  Count started = 0;
  const auto send_now = Clock::now();
  if (send_now - through < TokenBucket::burstWindow) started = dispatch(grant.available, send_now);
  if (started < grant.available) stats_.drop(send_now, grant.available - started);
}

Count Worker::dispatch(Count permits, Time send_now) {
  Count started = 0;
  std::size_t remaining = idle_count_;
  while (started < permits && remaining-- > 0) {
    const std::size_t idx = popIdle();
    auto& conn = *connections_[idx];
    const auto n = std::min<Count>(permits - started, conn.capacity());
    if (!n) continue;
    const auto result = conn.send(n, send_now, rng_, stats_, frame_heads_);
    started += result.started;
    if (result.started > 0 && earliest_check_ == Time::max()) {
      earliest_check_ = conn.nextCheck(true);
    }
    if (result.state_changed) need_full_scan_ = true;
    if (conn.capacity() > 0) markIdle(idx);
  }
  if (started > 0) pacer_.onSend();
  return started;
}

void Worker::run() {
#ifdef __APPLE__
  (void)pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0);
#endif
  bool started = false, admission_closed = false;
  bool have_now = false;
  Time now{};
  for (;;) {
    const Stage stage = run_.stage.load(std::memory_order_acquire);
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
    const bool do_scan =
        need_full_scan_ || stage != Stage::Measure || admission_closed || now >= earliest_check_;
    if (do_scan) {
      idle_head_ = idle_tail_ = idle_count_ = 0;
      std::fill(in_idle_.begin(), in_idle_.end(), 0);
      for (std::size_t i = 0; i < connections_.size(); ++i) {
        auto& conn = *connections_[i];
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
      admission_closed = interrupted || stage == Stage::Drain || now >= cutoff;
      if (admission_closed) need_full_scan_ = true;
    }

    if (do_scan || need_full_scan_ || stage != Stage::Measure || admission_closed) {
      earliest_check_ = Time::max();
      bool connected = true;
      bool empty = true;
      for (const auto& conn : connections_) {
        connected = connected && conn->ready();
        empty = empty && conn->outstanding() == 0;
        earliest_check_ = std::min(earliest_check_, conn->nextCheck(allow_connect));
      }
      if (stage == Stage::Prepare) ready_.store(connected, std::memory_order_release);
      if (admission_closed && empty) drained_.store(true, std::memory_order_release);
      need_full_scan_ = stage != Stage::Measure || admission_closed || !connected;
    }

    Time wake_at = std::min(started ? stats_.nextBoundary() : now + 1s, earliest_check_);
    if (started && !admission_closed) {
      wake_at = std::min(wake_at, run_.deadline);
      if (idle_count_ > 0 && run_.bucket.has_value()) {
        wake_at = std::min(wake_at, run_.bucket.value().nextArrival());
      }
    }

    const Time wait_now = (idle_count_ > 0 || do_scan) ? Clock::now() : now;
    const bool measuring = stage == Stage::Measure && !admission_closed;
    const bool can_coalesce =
        pacer_.coalesceEnabled() && measuring && idle_count_ == 0 && run_.cutoff() == run_.deadline;
    const auto plan = pacer_.planWait(measuring, can_coalesce, wake_at, wait_now);
    Clock::duration poll_delay = plan.poll_delay;
    if (plan.sleep_ns > 0) {
      WaitPacer::sleepBeforePoll(plan.sleep_ns);
      poll_delay = wake_at - Clock::now();
    }
    const int n = poll_.wait(poll_delay);
    if (n < 0 && errno != EINTR) throw std::runtime_error("worker socket poll failed");
    if (n <= 0) {
      pacer_.onEmptyPoll(plan.busy_polling);
      if (plan.busy_polling) pacer_.spinAfterEmptyPoll(wake_at);
      continue;
    }
    now = Clock::now();
    have_now = true;
    const auto& ready = poll_.readyIndices();
    pacer_.onReady(ready.size());
    for (std::size_t idx : ready) {
      const short events = poll_.takeRevents(idx);
      if (!events) continue;
      auto& conn = *connections_[idx];
      if (conn.onEvents(events, now, stats_, frame_heads_[0])) {
        need_full_scan_ = true;
      }
      if (conn.capacity() > 0) markIdle(idx);
    }
  }
}

}  // namespace benchmark
