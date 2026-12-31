#include "redis_proxy/client_session.h"

#include <csignal>
#include <iostream>
#include <memory>

#include "runtime_test.h"

int main() {
  std::signal(SIGPIPE, SIG_IGN);
  RunCoroutines([] {
    using namespace redis_proxy;
    Config cfg;
    cfg.max_pipeline_commands_per_read = 1;
    const std::string ping = "*1\r\n$4\r\nPING\r\n";
    cfg.max_request_bytes = ping.size();
    int listener = ListenForTest(&cfg.redis);
    BlockPool pool(64);
    CommandRules rules = CommandRules::Default();
    BackendPool backends(cfg, &pool);
    backends.start();
    WaitUntil([&] { return backends.channelForTest(0)->isHealthy(); });
    CoSocket backend(AcceptForTest(listener));
    IoBuffer backend_input(&pool);

    auto exercise = [&](bool invalid_suffix, bool half_close) {
      int fds[2];
      RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
      conn_util::SetNonBlocking(fds[0]);
      conn_util::SetNonBlocking(fds[1]);
      bool finished = false;
      auto session = std::make_unique<ClientSession>(fds[0], cfg, &rules, &backends, &pool);
      session->start([&](ClientSession*) {
        RP_REQUIRE(!co::co_is_enable_sys_hook());
        finished = true;
      });
      CoSocket client(fds[1]);
      IoBuffer client_input(&pool);
      const std::string request =
          invalid_suffix ? ping + "*1\r\n$4\r\nAUTH\r\n" : ping + ping + ping;
      RP_REQUIRE(client.writeAll(MakeBufferChain(&pool, request), 2000).ok());
      if (half_close) ::shutdown(client.fd(), SHUT_WR);
      const auto expected = invalid_suffix ? ping : ping + ping + ping;
      RequireEqual(ReadBytes(&backend, &backend_input, expected.size()), expected);
      const std::string replies = invalid_suffix ? "+PONG\r\n" : "+PONG\r\n+PONG\r\n+PONG\r\n";
      RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, replies), 2000).ok());
      std::string expected_reply = replies;
      if (invalid_suffix) expected_reply += "-ERR proxy rejected command\r\n";
      RequireEqual(ReadBytes(&client, &client_input, expected_reply.size()), expected_reply);
      client.close();
      WaitUntil([&] { return finished; });
      session.reset();
    };
    exercise(false, false);
    exercise(true, false);
    exercise(false, true);
    for (int i = 0; i < 32; ++i) exercise(false, true);

    // A rejected command must leave the connection usable, with replies in
    // request order even when valid commands are pipelined around it.
    int recovery_fds[2];
    RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, recovery_fds) == 0);
    conn_util::SetNonBlocking(recovery_fds[0]);
    conn_util::SetNonBlocking(recovery_fds[1]);
    Config recovery_config = cfg;
    recovery_config.max_request_bytes = 128;
    bool recovery_finished = false;
    auto recovery =
        std::make_unique<ClientSession>(recovery_fds[0], recovery_config, &rules, &backends, &pool);
    recovery->start([&](ClientSession*) { recovery_finished = true; });
    CoSocket recovery_client(recovery_fds[1]);
    IoBuffer recovery_input(&pool);
    const std::string rejected = "*2\r\n$10\r\nSMISMEMBER\r\n$1\r\ns\r\n";
    std::string recovery_pipeline = ping;
    recovery_pipeline += rejected;
    recovery_pipeline += ping;
    RP_REQUIRE(recovery_client.writeAll(MakeBufferChain(&pool, recovery_pipeline), 2000).ok());
    RequireEqual(ReadBytes(&backend, &backend_input, ping.size()), ping);
    RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, "+PONG\r\n"), 2000).ok());
    RequireEqual(ReadBytes(&backend, &backend_input, ping.size()), ping);
    RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, "+PONG\r\n"), 2000).ok());
    const std::string expected_replies = "+PONG\r\n-ERR wrong number of arguments\r\n+PONG\r\n";
    RequireEqual(ReadBytes(&recovery_client, &recovery_input, expected_replies.size()),
                 expected_replies);
    recovery_client.close();
    WaitUntil([&] { return recovery_finished; });
    recovery.reset();

    // An oversized single request is rejected without sending it downstream.
    int fds[2];
    RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, fds) == 0);
    conn_util::SetNonBlocking(fds[0]);
    conn_util::SetNonBlocking(fds[1]);
    bool finished = false;
    ClientSession limited(fds[0], cfg, &rules, &backends, &pool);
    limited.start([&](ClientSession*) { finished = true; });
    CoSocket client(fds[1]);
    IoBuffer input(&pool);
    RP_REQUIRE(
        client.writeAll(MakeBufferChain(&pool, "*2\r\n$3\r\nGET\r\n$1\r\nx\r\n"), 2000).ok());
    const std::string error = "-ERR proxy protocol error\r\n";
    RequireEqual(ReadBytes(&client, &input, error.size()), error);
    WaitUntil([&] { return finished; });
    RP_REQUIRE(backends.channelForTest(0)->queuedCommandCount() == 0);

    // Closing a client during a blocked output write must wake its reader too.
    int slow_fds[2];
    RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, slow_fds) == 0);
    conn_util::SetNonBlocking(slow_fds[0]);
    conn_util::SetNonBlocking(slow_fds[1]);
    int small_buffer = 1024;
    setsockopt(slow_fds[0], SOL_SOCKET, SO_SNDBUF, &small_buffer, sizeof(small_buffer));
    bool slow_finished = false;
    ClientSession slow(slow_fds[0], cfg, &rules, &backends, &pool);
    slow.start([&](ClientSession*) { slow_finished = true; });
    CoSocket slow_client(slow_fds[1]);
    RP_REQUIRE(slow_client.writeAll(MakeBufferChain(&pool, ping), 2000).ok());
    ReadBytes(&backend, &backend_input, ping.size());
    const std::string large_reply = "$1048576\r\n" + std::string(1048576, 'x') + "\r\n";
    RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, large_reply), 2000).ok());
    WaitUntil([&] { return backends.channelForTest(0)->queuedCommandCount() == 0; });
    slow_client.close();
    WaitUntil([&] { return slow_finished; });

    // A slow reader whose queued output exceeds max_client_output_bytes must be aborted.
    {
      int oom_fds[2];
      RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, oom_fds) == 0);
      conn_util::SetNonBlocking(oom_fds[0]);
      conn_util::SetNonBlocking(oom_fds[1]);
      int tiny_buf = 1024;
      setsockopt(oom_fds[0], SOL_SOCKET, SO_SNDBUF, &tiny_buf, sizeof(tiny_buf));
      Config bounded_cfg = cfg;
      bounded_cfg.max_client_output_bytes = 4096;
      bounded_cfg.max_pipeline_commands_per_read = 16;
      bool oom_finished = false;
      ClientSession oom_session(oom_fds[0], bounded_cfg, &rules, &backends, &pool);
      oom_session.start([&](ClientSession*) { oom_finished = true; });
      CoSocket oom_client(oom_fds[1]);
      RP_REQUIRE(oom_client.writeAll(MakeBufferChain(&pool, ping + ping), 2000).ok());
      ReadBytes(&backend, &backend_input, ping.size() * 2);
      const std::string reply_chunk = "$8192\r\n" + std::string(8192, 'a') + "\r\n";
      RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, reply_chunk + reply_chunk), 2000).ok());
      WaitUntil([&] { return oom_finished; });
      RP_REQUIRE(backends.channelForTest(0)->queuedCommandCount() == 0);
      oom_client.close();
    }

    // Single reply exceeding max_client_output_bytes aborts before writing any bytes.
    {
      int single_oom_fds[2];
      RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, single_oom_fds) == 0);
      conn_util::SetNonBlocking(single_oom_fds[0]);
      conn_util::SetNonBlocking(single_oom_fds[1]);
      Config bounded_cfg = cfg;
      bounded_cfg.max_client_output_bytes = 4096;
      bool single_oom_finished = false;
      ClientSession single_oom(single_oom_fds[0], bounded_cfg, &rules, &backends, &pool);
      single_oom.start([&](ClientSession*) { single_oom_finished = true; });
      CoSocket single_oom_client(single_oom_fds[1]);
      IoBuffer single_oom_in(&pool);
      RP_REQUIRE(single_oom_client.writeAll(MakeBufferChain(&pool, ping), 2000).ok());
      ReadBytes(&backend, &backend_input, ping.size());
      const std::string reply_chunk = "$8192\r\n" + std::string(8192, 'z') + "\r\n";
      RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, reply_chunk), 2000).ok());
      WaitUntil([&] { return single_oom_finished; });
      RP_REQUIRE(!single_oom_client.readSome(&single_oom_in, 2000).ok());
      RP_REQUIRE(single_oom_in.readableBytes() == 0);
      single_oom_client.close();
    }

    // Partial write on a large reply must resume from the exact offset and keep
    // subsequent replies strictly ordered without duplicated or dropped bytes.
    {
      int partial_fds[2];
      RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, partial_fds) == 0);
      conn_util::SetNonBlocking(partial_fds[0]);
      conn_util::SetNonBlocking(partial_fds[1]);
      int tiny_buf = 1024;
      setsockopt(partial_fds[0], SOL_SOCKET, SO_SNDBUF, &tiny_buf, sizeof(tiny_buf));
      setsockopt(partial_fds[1], SOL_SOCKET, SO_RCVBUF, &tiny_buf, sizeof(tiny_buf));
      Config partial_cfg = cfg;
      partial_cfg.max_pipeline_commands_per_read = 4;
      bool partial_finished = false;
      ClientSession partial(partial_fds[0], partial_cfg, &rules, &backends, &pool);
      partial.start([&](ClientSession*) { partial_finished = true; });
      CoSocket partial_client(partial_fds[1]);
      IoBuffer partial_in(&pool);
      RP_REQUIRE(partial_client.writeAll(MakeBufferChain(&pool, ping), 2000).ok());
      ReadBytes(&backend, &backend_input, ping.size());
      std::string payload(256 * 1024, '\0');
      for (std::size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>('a' + (i % 26));
      }
      const std::string big_reply =
          "$" + std::to_string(payload.size()) + "\r\n" + payload + "\r\n";
      RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, big_reply), 2000).ok());
      WaitUntil([&] { return backends.channelForTest(0)->queuedCommandCount() == 0; });
      RP_REQUIRE(partial_client.writeAll(MakeBufferChain(&pool, ping), 2000).ok());
      ReadBytes(&backend, &backend_input, ping.size());
      const std::string second_reply = "+SECOND\r\n";
      RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, second_reply), 2000).ok());
      RequireEqual(ReadBytes(&partial_client, &partial_in, big_reply.size() + second_reply.size()),
                   big_reply + second_reply);
      partial_client.close();
      WaitUntil([&] { return partial_finished; });
    }

    // While writerLoop is blocked in-flight (queue empty, writer_active_ == true),
    // in-flight bytes must still count toward max_client_output_bytes when a
    // subsequent reply arrives (direct-write exclusion is also verified by TLA+ TLA-M1).
    {
      int inflight_fds[2];
      RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, inflight_fds) == 0);
      conn_util::SetNonBlocking(inflight_fds[0]);
      conn_util::SetNonBlocking(inflight_fds[1]);
      int tiny_buf = 1024;
      setsockopt(inflight_fds[0], SOL_SOCKET, SO_SNDBUF, &tiny_buf, sizeof(tiny_buf));
      setsockopt(inflight_fds[1], SOL_SOCKET, SO_RCVBUF, &tiny_buf, sizeof(tiny_buf));
      Config inflight_cfg = cfg;
      inflight_cfg.max_client_output_bytes = 200 * 1024;
      inflight_cfg.max_pipeline_commands_per_read = 4;
      bool inflight_finished = false;
      ClientSession inflight_session(inflight_fds[0], inflight_cfg, &rules, &backends, &pool);
      inflight_session.start([&](ClientSession*) { inflight_finished = true; });
      CoSocket inflight_client(inflight_fds[1]);
      RP_REQUIRE(inflight_client.writeAll(MakeBufferChain(&pool, ping), 2000).ok());
      ReadBytes(&backend, &backend_input, ping.size());
      const std::string first_reply = "$150000\r\n" + std::string(150000, 'a') + "\r\n";
      RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, first_reply), 2000).ok());
      WaitUntil([&] { return backends.channelForTest(0)->queuedCommandCount() == 0; });
      // Let writerLoop pop the first reply and block in writeRemaining.
      co::co_poll(nullptr, 0, 5);
      RP_REQUIRE(!inflight_finished);
      RP_REQUIRE(inflight_client.writeAll(MakeBufferChain(&pool, ping), 2000).ok());
      ReadBytes(&backend, &backend_input, ping.size());
      // Alone 100 KB fits in 200 KB, but combined with the in-flight ~149 KB it overflows.
      const std::string second_reply = "$100000\r\n" + std::string(100000, 'b') + "\r\n";
      RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, second_reply), 2000).ok());
      WaitUntil([&] { return inflight_finished; });
      RP_REQUIRE(backends.channelForTest(0)->queuedCommandCount() == 0);
      inflight_client.close();
    }

    // Draining after a protocol error must flush pending replies then final_error_.
    {
      int drain_fds[2];
      RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, drain_fds) == 0);
      conn_util::SetNonBlocking(drain_fds[0]);
      conn_util::SetNonBlocking(drain_fds[1]);
      Config drain_cfg = cfg;
      drain_cfg.max_pipeline_commands_per_read = 4;
      bool drain_finished = false;
      ClientSession draining(drain_fds[0], drain_cfg, &rules, &backends, &pool);
      draining.start([&](ClientSession*) { drain_finished = true; });
      CoSocket drain_client(drain_fds[1]);
      IoBuffer drain_in(&pool);
      RP_REQUIRE(drain_client.writeAll(MakeBufferChain(&pool, ping + "BAD\r\n"), 2000).ok());
      ReadBytes(&backend, &backend_input, ping.size());
      RP_REQUIRE(backend.writeAll(MakeBufferChain(&pool, "+PONG\r\n"), 2000).ok());
      const std::string expected_drain = "+PONG\r\n-ERR proxy protocol error\r\n";
      RequireEqual(ReadBytes(&drain_client, &drain_in, expected_drain.size()), expected_drain);
      WaitUntil([&] { return drain_finished; });
      drain_client.close();
    }

    int failed_fds[2];
    RP_REQUIRE(socketpair(AF_UNIX, SOCK_STREAM, 0, failed_fds) == 0);
    conn_util::SetNonBlocking(failed_fds[0]);
    conn_util::SetNonBlocking(failed_fds[1]);
    bool failed_finished = false;
    ClientSession failed(failed_fds[0], cfg, &rules, &backends, &pool);
    failed.start([&](ClientSession*) { failed_finished = true; });
    CoSocket failed_client(failed_fds[1]);
    RP_REQUIRE(failed_client.writeAll(MakeBufferChain(&pool, ping), 2000).ok());
    ReadBytes(&backend, &backend_input, ping.size());
    backend.close();
    WaitUntil([&] { return failed_finished; });
    RP_REQUIRE(!failed_client.readSome(&input, 2000).ok());
    backends.stop();
    WaitUntil([&] { return backends.isStopped(); });
    close(listener);
  });
  std::cout << "client_session_test passed\n";
}
