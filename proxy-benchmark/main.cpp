#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <csignal>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <thread>

#include "metrics.h"
#include "worker.h"
#include "workload.h"

namespace benchmark {

static_assert(std::atomic<bool>::is_always_lock_free, "SIGINT flag must be signal-safe");
std::atomic<bool> interrupted{false};

namespace {

using namespace std::chrono_literals;
using Workers = std::vector<std::unique_ptr<Worker>>;

void checkWorkers(const Workers& workers) {
  for (auto& w : workers) {
    if (w->failed()) throw std::runtime_error(w->error());
  }
}

class Output {
 public:
  Output(Reports& reports, std::size_t producers, Count rate)
      : reports_(reports), producers_(producers), rate_(rate) {}

  void print(Time start, Time through, bool final) {
    auto seconds = std::chrono::duration<double>(through - start).count();
    while (static_cast<double>(index_) < seconds) {
      double duration = std::min(1.0, seconds - static_cast<double>(index_));
      if (!final && duration < 1) break;
      Window w;
      if (!reports_.take(index_, producers_, w)) break;
      ++index_;
      Count settled = w.latency.count();
      total_latency_.merge(w.latency);
      started_ += w.started;
      sent_ += w.sent;
      failures_.merge(w.failures);
      success_ += settled - w.failures.total();
      dropped_ += w.dropped;
      auto inflight = started_ - success_ - failures_.total();
      std::cout << std::fixed << std::setprecision(3) << index_ - 1 + duration << ' ' << rate_
                << ' ' << w.sent / duration << ' ' << settled / duration << ' '
                << w.failures.total() / duration << ' ' << w.dropped / duration << ' ' << inflight;
      if (!settled) {
        std::cout << " - - - - - -";
      } else {
        const auto avg_ns = static_cast<Count>(std::llround(w.latency.averageNs()));
        std::cout << ' ' << avg_ns << ' ' << w.latency.percentileNs(5000) << ' '
                  << w.latency.percentileNs(9900) << ' ' << w.latency.percentileNs(9990) << ' '
                  << w.latency.percentileNs(9999) << ' ' << w.latency.maximumNs();
      }
      std::cout << '\n' << std::flush;
    }
  }

  void summary(Count planned) const {
    const auto avg_ns =
        total_latency_.count() ? static_cast<Count>(std::llround(total_latency_.averageNs())) : 0;
    std::cout << "summary planned=" << planned << " sent=" << sent_ << " success=" << success_
              << " failed=" << failures_.total() << " dropped=" << dropped_
              << " timeouts=" << failures_.timeout << " disconnected=" << failures_.disconnected
              << " reply_errors=" << failures_.reply << " avg_ns=" << avg_ns
              << " p50_ns=" << total_latency_.percentileNs(5000)
              << " p99_ns=" << total_latency_.percentileNs(9900)
              << " p999_ns=" << total_latency_.percentileNs(9990)
              << " p9999_ns=" << total_latency_.percentileNs(9999)
              << " max_ns=" << total_latency_.maximumNs() << '\n'
              << std::flush;
    if (planned != success_ + failures_.total() + dropped_ ||
        started_ != success_ + failures_.total())
      throw std::runtime_error("request accounting mismatch after drain");
  }

 private:
  Reports& reports_;
  std::size_t producers_;
  Count rate_, index_ = 0, started_ = 0, sent_ = 0, success_ = 0, dropped_ = 0;
  Failures failures_;
  Histogram total_latency_;
};

void measure(const Options& options, const Workload& workload) {
  RunState run(interrupted);
  Reports reports;
  Timeline scheduler(reports);
  Workers workers;
  auto enter = [&](Stage stage) {
    run.stage.store(stage);
    for (const auto& worker : workers) worker->wake();
  };
  try {
    for (std::size_t i = 0; i < options.threads; ++i) {
      workers.push_back(std::make_unique<Worker>(options, workload, i, run, reports));
      workers.back()->launch();
    }
    Time connect_limit = Clock::now() + std::chrono::milliseconds(options.timeout_ms);
    while (!std::all_of(workers.begin(), workers.end(), [](auto& w) { return w->ready(); })) {
      checkWorkers(workers);
      if (interrupted) throw std::runtime_error("connection setup interrupted");
      if (Clock::now() >= connect_limit)
        throw std::runtime_error("could not connect all clients to " + options.server.toString());
      std::this_thread::sleep_for(1ms);
    }

    std::cout << "sec target_qps sent_qps total_qps fail_qps dropped_qps inflight "
                 "avg_ns p50_ns p99_ns p999_ns p9999_ns max_ns\n"
              << std::flush;
    run.start = Clock::now();
    scheduler.start(run.start);
    TokenBucket& bucket = run.bucket.emplace(options.qps, run.start);
    run.deadline = run.start + std::chrono::seconds(options.seconds);
    Output output(reports, workers.size() + 1, options.qps);
    auto drained = [&] {
      return std::all_of(workers.begin(), workers.end(), [](auto& w) { return w->drained(); });
    };
    enter(Stage::Measure);

    Time stop;
    for (;;) {
      const auto now = Clock::now();
      const auto cutoff = run.cutoff();
      stop = std::min(now, cutoff);
      scheduler.drop(now, bucket.acquire(stop, 0).dropped);
      output.print(run.start, now, false);
      checkWorkers(workers);
      if (now >= cutoff) break;
      std::this_thread::sleep_until(std::min(now + TokenBucket::burstWindow, cutoff));
    }

    enter(Stage::Drain);
    while (!drained()) {
      checkWorkers(workers);
      const auto now = Clock::now();
      if (now - stop >= TokenBucket::burstWindow) {
        scheduler.drop(now, bucket.discardThrough(stop));
      } else {
        scheduler.advance(now);
      }
      output.print(run.start, now, false);
      std::this_thread::sleep_for(1ms);
    }
    scheduler.drop(Clock::now(), bucket.discardThrough(stop));
    run.finish = Clock::now();
    enter(Stage::Finish);
    scheduler.close(run.finish);
    for (auto& worker : workers) worker->join();
    checkWorkers(workers);
    output.print(run.start, run.finish, true);
    output.summary(bucket.planned());
  } catch (...) {
    enter(Stage::Abort);
    throw;
  }
}

}  // namespace
}  // namespace benchmark

int main(int argc, char** argv) {
  using namespace benchmark;
  if (argc == 2 && std::string_view(argv[1]) == "--help") {
    usage(std::cout);
    return 0;
  }
  Options options;
  Workload workload;
  std::string error;
  if (!parseOptions(argc, argv, options, error) || !workload.compile(options, error)) {
    std::cerr << error << '\n';
    usage(std::cerr);
    return 2;
  }
  std::signal(SIGPIPE, SIG_IGN);
  std::signal(SIGINT, [](int) { interrupted.store(true); });
  try {
    if (interrupted) throw std::runtime_error("interrupted before measurement");
    measure(options, workload);
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
  return 0;
}
