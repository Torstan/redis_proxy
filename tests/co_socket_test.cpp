#include "redis_proxy/co_socket.h"

#include <pthread.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <iostream>
#include <thread>

#include "co_routine.h"
#include "conn_util/socket_utils.h"
#include "redis_proxy/buffer.h"
#include "test_common.h"

namespace {
std::atomic<int> g_alarm_count{0};
void HandleAlarm(int) { g_alarm_count.fetch_add(1, std::memory_order_relaxed); }

void BlockAlarmOnCurrentThread() {
  sigset_t set;
  sigemptyset(&set);
  sigaddset(&set, SIGALRM);
  pthread_sigmask(SIG_BLOCK, &set, nullptr);
}
}  // namespace

int main() {
  int fds[2];
  RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
  RP_REQUIRE(conn_util::SetNonBlocking(fds[0]) == 0);
  RP_REQUIRE(conn_util::SetNonBlocking(fds[1]) == 0);

  redis_proxy::BlockPool pool(64);
  redis_proxy::IoBuffer input(&pool);
  redis_proxy::BufferChain output;

  {
    redis_proxy::BufferBlock* block = pool.acquire();
    std::memcpy(block->writePtr(), "hello", 5);
    block->advanceEnd(5);
    output.append(redis_proxy::BufferSlice::retain(block, block->begin(), block->size()));
    block->release();
  }
  {
    redis_proxy::BufferBlock* block = pool.acquire();
    std::memcpy(block->writePtr(), " world", 6);
    block->advanceEnd(6);
    output.append(redis_proxy::BufferSlice::retain(block, block->begin(), block->size()));
    block->release();
  }

  bool done = false;
  co::Coroutine* writer = co::co_create([&]() {
    RP_REQUIRE(!co::co_is_enable_sys_hook());
    redis_proxy::CoSocket sock(fds[0]);
    RP_REQUIRE(sock.writeAll(output, 1000).ok());
    sock.close();
  });
  co::Coroutine* reader = co::co_create([&]() {
    RP_REQUIRE(!co::co_is_enable_sys_hook());
    redis_proxy::CoSocket sock(fds[1]);
    RP_REQUIRE(sock.readSome(&input, 1000).ok());
    while (input.readableBytes() < 11) {
      RP_REQUIRE(sock.readSome(&input, 1000).ok());
    }
    RequireEqual(input.readableView(), "hello world");
    sock.close();
    done = true;
  });
  co::co_resume(writer);
  co::co_resume(reader);
  co::co_eventloop([](void* arg) -> int { return *static_cast<bool*>(arg) ? -1 : 0; }, &done);

  // EINTR during readSome and writeAll must be retried rather than treated as I/O failure.
  struct sigaction sa{};
  sa.sa_handler = HandleAlarm;
  sigemptyset(&sa.sa_mask);
  sa.sa_flags = 0;  // Explicitly omit SA_RESTART so syscalls return EINTR.
  struct sigaction old_sa{};
  RP_REQUIRE(sigaction(SIGALRM, &sa, &old_sa) == 0);

  {
    int eintr_fds[2];
    RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, eintr_fds) == 0);
    g_alarm_count.store(0);
    std::thread delayed_writer([fd = eintr_fds[0]] {
      BlockAlarmOnCurrentThread();
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      const char msg[] = "ok";
      (void)::write(fd, msg, 2);
      ::close(fd);
    });
    itimerval timer{};
    timer.it_value.tv_usec = 15000;
    RP_REQUIRE(setitimer(ITIMER_REAL, &timer, nullptr) == 0);
    redis_proxy::CoSocket sock(eintr_fds[1]);
    redis_proxy::IoBuffer eintr_in(&pool);
    const auto st = sock.readSome(&eintr_in, 1000);
    delayed_writer.join();
    RP_REQUIRE(g_alarm_count.load() > 0);
    RP_REQUIRE(st.ok());
    RequireEqual(eintr_in.readableView(), "ok");
  }

  {
    int eintr_fds[2];
    RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, eintr_fds) == 0);
    int small_buf = 4096;
    setsockopt(eintr_fds[0], SOL_SOCKET, SO_SNDBUF, &small_buf, sizeof(small_buf));
    setsockopt(eintr_fds[1], SOL_SOCKET, SO_RCVBUF, &small_buf, sizeof(small_buf));
    const std::string payload(128 * 1024, 'z');
    auto chain = redis_proxy::MakeBufferChain(&pool, payload);
    g_alarm_count.store(0);
    std::string received;
    std::thread delayed_reader([fd = eintr_fds[1], &received] {
      BlockAlarmOnCurrentThread();
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      char buf[4096];
      for (;;) {
        const ssize_t n = ::read(fd, buf, sizeof(buf));
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) break;
        received.append(buf, static_cast<std::size_t>(n));
      }
      ::close(fd);
    });
    itimerval timer{};
    timer.it_value.tv_usec = 15000;
    RP_REQUIRE(setitimer(ITIMER_REAL, &timer, nullptr) == 0);
    redis_proxy::CoSocket sock(eintr_fds[0]);
    const auto st = sock.writeAll(chain, 1000);
    sock.close();
    delayed_reader.join();
    RP_REQUIRE(g_alarm_count.load() > 0);
    RP_REQUIRE(st.ok());
    RP_REQUIRE(received == payload);
  }

  sigaction(SIGALRM, &old_sa, nullptr);

  // Bug 3b regression: writeRemaining must enforce total write_timeout_ms across
  // partial writes rather than resetting the full timeout on every small drain.
  {
    int slow_fds[2];
    RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, slow_fds) == 0);
    RP_REQUIRE(conn_util::SetNonBlocking(slow_fds[0]) == 0);
    int small_buf = 4096;
    setsockopt(slow_fds[0], SOL_SOCKET, SO_SNDBUF, &small_buf, sizeof(small_buf));
    setsockopt(slow_fds[1], SOL_SOCKET, SO_RCVBUF, &small_buf, sizeof(small_buf));
    const std::string payload(256 * 1024, 's');
    auto chain = redis_proxy::MakeBufferChain(&pool, payload);
    std::atomic<bool> stop_reader{false};
    std::thread drip_reader([fd = slow_fds[1], &stop_reader] {
      char buf[4096];
      const auto limit = std::chrono::steady_clock::now() + std::chrono::milliseconds(400);
      while (!stop_reader.load(std::memory_order_relaxed)) {
        if (std::chrono::steady_clock::now() < limit) {
          std::this_thread::sleep_for(std::chrono::milliseconds(35));
        }
        const ssize_t n = ::read(fd, buf, sizeof(buf));
        if (n == 0 || (n < 0 && errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK)) break;
      }
      ::close(fd);
    });
    redis_proxy::CoSocket sock(slow_fds[0]);
    redis_proxy::Status st = redis_proxy::Status::Ok();
    long long elapsed_ms = 0;
    bool slow_done = false;
    co::Coroutine* slow_writer = co::co_create([&]() {
      const auto start = std::chrono::steady_clock::now();
      st = sock.writeAll(chain, 90);
      elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - start)
                       .count();
      sock.close();
      slow_done = true;
    });
    co::co_resume(slow_writer);
    co::co_eventloop([](void* arg) -> int { return *static_cast<bool*>(arg) ? -1 : 0; },
                     &slow_done);
    stop_reader.store(true, std::memory_order_relaxed);
    drip_reader.join();
    RP_REQUIRE(!st.ok());
    RP_REQUIRE(elapsed_ms < 300);
  }

  // ReadResult distinguishes kTimeout, kClosed, and kError, and reset() clears short-read wait.
  {
    static_assert(sizeof(redis_proxy::CoSocket) <= 2 * sizeof(void*),
                  "next_read_wait_ should fit in CoSocket alignment padding");

    int idle_fds[2];
    RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, idle_fds) == 0);
    RP_REQUIRE(conn_util::SetNonBlocking(idle_fds[0]) == 0);
    RP_REQUIRE(conn_util::SetNonBlocking(idle_fds[1]) == 0);

    redis_proxy::CoSocket::ReadResult timeout_res;
    redis_proxy::CoSocket::ReadResult closed_res;
    redis_proxy::CoSocket::ReadResult error_res;
    bool outcomes_done = false;
    co::Coroutine* reader_co = co::co_create([&]() {
      redis_proxy::CoSocket sock(idle_fds[0]);
      redis_proxy::IoBuffer buf(&pool);

      // 1) Idle nonblocking socket hits kTimeout.
      timeout_res = sock.readSome(&buf, 30);

      // 2) Short read followed by peer close yields kOk then kClosed.
      const char msg[] = "hi";
      RP_REQUIRE(::write(idle_fds[1], msg, 2) == 2);
      const auto ok_res = sock.readSome(&buf, 1000);
      RP_REQUIRE(ok_res.ok());
      RequireEqual(buf.readableView(), "hi");
      ::close(idle_fds[1]);
      idle_fds[1] = -1;
      closed_res = sock.readSome(&buf, 1000);

      // 3) Invalid fd returns kError (not kTimeout or kClosed).
      sock.close();
      error_res = sock.readSome(&buf, 100);
      outcomes_done = true;
    });
    co::co_resume(reader_co);
    co::co_eventloop([](void* arg) -> int { return *static_cast<bool*>(arg) ? -1 : 0; },
                     &outcomes_done);
    co::co_free(reader_co);

    RP_REQUIRE(!timeout_res.ok() && timeout_res.timedOut() && !timeout_res.closed());
    RP_REQUIRE(!closed_res.ok() && !closed_res.timedOut() && closed_res.closed());
    RP_REQUIRE(error_res.kind == redis_proxy::CoSocket::ReadResult::Kind::kError &&
               !error_res.ok() && !error_res.timedOut() && !error_res.closed() &&
               error_res.status.message() != "read timeout");

    // 4) reset() clears next_read_wait_ after a short read so a fresh fd reads immediately,
    //    while a subsequent read without reset() enters waitRead() (proving next_read_wait_==true
    //    and exercising the waitRead() < 0 kError path without misreporting "read timeout").
    int pair1[2];
    int pair2[2];
    RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, pair1) == 0);
    RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, pair2) == 0);
    RP_REQUIRE(::write(pair1[1], "a", 1) == 1);
    RP_REQUIRE(::write(pair2[1], "bc", 2) == 2);
    redis_proxy::CoSocket reuse_sock(pair1[0]);
    redis_proxy::IoBuffer reuse_buf(&pool);
    RP_REQUIRE(reuse_sock.readSome(&reuse_buf, 100).ok());  // short read sets next_read_wait_
    reuse_sock.reset(pair2[0]);                             // must clear next_read_wait_
    RP_REQUIRE(reuse_sock.readSome(&reuse_buf, 100).ok());  // outside eventloop: direct RawRead
    RequireEqual(reuse_buf.readableView(), "abc");
    RP_REQUIRE(::write(pair2[1], "d", 1) == 1);
    const auto wait_err = reuse_sock.readSome(&reuse_buf, 100);
    RP_REQUIRE(wait_err.kind == redis_proxy::CoSocket::ReadResult::Kind::kError &&
               wait_err.status.code() == redis_proxy::StatusCode::kIoError &&
               wait_err.status.message() != "read timeout");
    reuse_sock.close();
    ::close(pair1[1]);
    ::close(pair2[1]);
  }

  std::cout << "co_socket_test passed\n";
  return 0;
}
