#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <iostream>
#include <string_view>
#include <thread>

#include "conn_util/socket_utils.h"
#include "metrics.h"
#include "poll_set.h"
#include "test_common.h"
#include "wait_pacer.h"

namespace {

using namespace std::chrono_literals;
using namespace benchmark;

bool WriteAllFd(int fd, std::string_view data) {
  while (!data.empty()) {
    const ssize_t n = ::write(fd, data.data(), data.size());
    if (n > 0) {
      data.remove_prefix(static_cast<std::size_t>(n));
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    return false;
  }
  return true;
}

void TestWaitPacer() {
  const Time t0{};

  // Busy-poll entry, expiry, and activity reset (cross-platform).
  {
    WaitPacer pacer(true, 16, true, 50us);
    const Time wake = t0 + 1ms;

    auto p1 = pacer.planWait(true, true, wake, t0);
    RP_REQUIRE(p1.busy_polling && p1.poll_delay == Clock::duration::zero() && p1.sleep_ns == 0);

    auto p2 = pacer.planWait(true, true, wake, t0 + 49us);
    RP_REQUIRE(p2.busy_polling && p2.poll_delay == Clock::duration::zero() && p2.sleep_ns == 0);

    auto p3 = pacer.planWait(true, true, wake, t0 + 50us);
    RP_REQUIRE(!p3.busy_polling && p3.poll_delay == (wake - (t0 + 50us)));

    // onSend() resets idle_since_ so busy-polling engages again immediately.
    pacer.onSend();
    auto p4 = pacer.planWait(true, true, wake, t0 + 100us);
    RP_REQUIRE(p4.busy_polling && p4.poll_delay == Clock::duration::zero());

    // onReady() also resets idle_since_.
    auto p5 = pacer.planWait(true, true, wake, t0 + 200us);
    RP_REQUIRE(!p5.busy_polling);
    pacer.onReady(1);
    auto p6 = pacer.planWait(true, true, wake, t0 + 210us);
    RP_REQUIRE(p6.busy_polling && p6.poll_delay == Clock::duration::zero());
  }

  // Coalescing hysteresis and busy-poll mutual exclusion.
  {
    WaitPacer pacer(true, 16, true, 0us);
    const Time wake = t0 + 5ms;
#ifdef __APPLE__
    RP_REQUIRE(pacer.coalesceEnabled());
    // 16 conns -> target_batch = min(16 * 3 / 4, 32) = 12. ready = 1 (< 6) ramps up after 2 ticks.
    pacer.onReady(1);
    RP_REQUIRE(pacer.planWait(true, true, wake, t0).sleep_ns == 0);  // streak 0 -> 1
    pacer.onReady(1);
    RP_REQUIRE(pacer.planWait(true, true, wake, t0).sleep_ns == 0);  // streak 1 -> 2
    pacer.onReady(1);
    RP_REQUIRE(pacer.planWait(true, true, wake, t0).sleep_ns == 50000);  // 50 us
    pacer.onReady(1);
    RP_REQUIRE(pacer.planWait(true, true, wake, t0).sleep_ns == 75000);  // 75 us
    pacer.onReady(1);
    RP_REQUIRE(pacer.planWait(true, true, wake, t0).sleep_ns == 100000);  // 100 us cap
    pacer.onReady(1);
    RP_REQUIRE(pacer.planWait(true, true, wake, t0).sleep_ns == 100000);

    // Clipping to wake_at - now.
    pacer.onReady(1);
    RP_REQUIRE(pacer.planWait(true, true, t0 + 30us, t0).sleep_ns == 30000);

    // Step-down when ready >= target_batch (12).
    pacer.onReady(12);
    RP_REQUIRE(pacer.planWait(true, true, wake, t0).sleep_ns == 75000);
    pacer.onReady(12);
    RP_REQUIRE(pacer.planWait(true, true, wake, t0).sleep_ns == 50000);

    // Empty poll resets last_ready_count_ and zeroes coalescing on next planWait.
    pacer.onEmptyPoll(false);
    RP_REQUIRE(pacer.planWait(true, true, wake, t0).sleep_ns == 0);

    // Single-threaded, <4 conns, or disabled statically disables coalescing.
    WaitPacer single(false, 16, true, 0us);
    RP_REQUIRE(!single.coalesceEnabled());
    for (int i = 0; i < 4; ++i) {
      single.onReady(1);
      RP_REQUIRE(single.planWait(true, true, wake, t0).sleep_ns == 0);
    }
    WaitPacer few(true, 3, true, 0us);
    RP_REQUIRE(!few.coalesceEnabled());
    for (int i = 0; i < 4; ++i) {
      few.onReady(1);
      RP_REQUIRE(few.planWait(true, true, wake, t0).sleep_ns == 0);
    }
    WaitPacer disabled(true, 16, false, 0us);
    RP_REQUIRE(!disabled.coalesceEnabled());
    for (int i = 0; i < 4; ++i) {
      disabled.onReady(1);
      RP_REQUIRE(disabled.planWait(true, true, wake, t0).sleep_ns == 0);
    }

    // Mutual exclusion: busy-polling suppresses and resets previously active coalescer state.
    WaitPacer both(true, 16, true, 20us);
    both.onReady(1);
    RP_REQUIRE(both.planWait(false, true, wake, t0).sleep_ns == 0);
    both.onReady(1);
    RP_REQUIRE(both.planWait(false, true, wake, t0).sleep_ns == 0);
    both.onReady(1);
    RP_REQUIRE(both.planWait(false, true, wake, t0).sleep_ns == 50000);

    both.onReady(1);
    auto bp = both.planWait(true, true, wake, t0);
    RP_REQUIRE(bp.busy_polling && bp.sleep_ns == 0);

    // After busy-poll expires, coalescer must rebuild streak from 0 (not sleep immediately).
    both.onReady(1);
    RP_REQUIRE(both.planWait(false, true, wake, t0 + 30us).sleep_ns == 0);
    both.onReady(1);
    RP_REQUIRE(both.planWait(false, true, wake, t0 + 30us).sleep_ns == 0);
    both.onReady(1);
    RP_REQUIRE(both.planWait(false, true, wake, t0 + 30us).sleep_ns == 50000);
#else
    RP_REQUIRE(!pacer.coalesceEnabled());
    for (int i = 0; i < 4; ++i) {
      pacer.onReady(1);
      auto p = pacer.planWait(true, true, wake, t0);
      RP_REQUIRE(!p.busy_polling && p.sleep_ns == 0 && p.poll_delay == (wake - t0));
    }
#endif
  }
}

void TestPollSetDetachAndWake() {
  // Detach before ::close() drops pending changes and cleanly re-registers a reused fd.
  PollSet poll(1);
  int pair1[2];
  RP_REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair1) == 0);
  RP_REQUIRE(conn_util::SetNonBlocking(pair1[0]) == 0);
  auto slot = poll.slot(0);
  slot.update(pair1[0], POLLIN | POLLOUT);
  slot.detach();
  ::close(pair1[0]);
  ::close(pair1[1]);

  int pair2[2];
  RP_REQUIRE(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair2) == 0);
  RP_REQUIRE(conn_util::SetNonBlocking(pair2[0]) == 0);
  slot.update(pair2[0], POLLIN);
  RP_REQUIRE(WriteAllFd(pair2[1], "x"));
  const int n = poll.wait(200ms);
  RP_REQUIRE(n > 0);
  RP_REQUIRE(poll.readyIndices().size() == 1 && poll.readyIndices()[0] == 0);
  const short ev = poll.takeRevents(0);
  RP_REQUIRE((static_cast<unsigned>(ev) & static_cast<unsigned>(POLLIN)) != 0);
  slot.detach();
  ::close(pair2[0]);
  ::close(pair2[1]);

  // Cross-thread wake() interrupts PollSet::wait() promptly.
  PollSet wake_poll(1);
  std::thread waker([&wake_poll] {
    std::this_thread::sleep_for(15ms);
    wake_poll.wake();
  });
  const Time start = Clock::now();
  const int wn = wake_poll.wait(2s);
  const auto elapsed = Clock::now() - start;
  waker.join();
  RP_REQUIRE(wn >= 0);
  RP_REQUIRE(elapsed < 1s);
}

}  // namespace

int main() {
  TestWaitPacer();
  TestPollSetDetachAndWake();
  std::cout << "benchmark_io_test passed\n";
  return 0;
}
