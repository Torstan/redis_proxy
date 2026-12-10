#include "redis_proxy/buffer.h"
#include "redis_proxy/co_socket.h"
#include "conn_util/socket_utils.h"
#include "test_common.h"

#include "co_routine.h"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstring>
#include <iostream>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <thread>
#include <unistd.h>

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
    output.append(
        redis_proxy::BufferSlice::retain(block, block->begin(), block->size()));
    block->release();
  }
  {
    redis_proxy::BufferBlock* block = pool.acquire();
    std::memcpy(block->writePtr(), " world", 6);
    block->advanceEnd(6);
    output.append(
        redis_proxy::BufferSlice::retain(block, block->begin(), block->size()));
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
  co::co_eventloop(
      [](void* arg) -> int { return *static_cast<bool*>(arg) ? -1 : 0; },
      &done);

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

  std::cout << "co_socket_test passed\n";
  return 0;
}
