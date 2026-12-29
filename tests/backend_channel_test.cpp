#include "redis_proxy/backend_channel.h"

#include <csignal>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>

#include "redis/resp.h"
#include "runtime_test.h"

class FakeSink : public redis_proxy::ReplySink {
 public:
  void onBackendReply(redis_proxy::BufferChain reply) override {
    RP_REQUIRE(!co::co_is_enable_sys_hook());
    replies.push_back(reply.toStringForTest());
    if (on_reply) on_reply();
  }
  void onBackendFailure(const redis_proxy::Status&) override { ++failures; }
  std::vector<std::string> replies;
  std::function<void()> on_reply;
  int failures = 0;
};

int main() {
  std::signal(SIGPIPE, SIG_IGN);
  RunCoroutines([] {
    using namespace redis_proxy;
    Config cfg;
    int listener = ListenForTest(&cfg.redis);
    const int receive_buffer = 64 * 1024;
    RP_REQUIRE(
        setsockopt(listener, SOL_SOCKET, SO_RCVBUF, &receive_buffer, sizeof(receive_buffer)) == 0);
    BlockPool pool(32768);
    BackendChannel channel(cfg.redis, &pool);
    FakeSink a, b;
    const std::string ping = "*1\r\n$4\r\nPING\r\n";
    RP_REQUIRE(!channel.submit(&a, MakeBufferChain(&pool, ping), 1));
    channel.start(cfg);
    WaitUntil([&] { return channel.isHealthy(); });
    CoSocket peer(AcceptForTest(listener));
    IoBuffer input(&pool);

    RP_REQUIRE(channel.submit(&a, MakeBufferChain(&pool, ping), 1));
    RP_REQUIRE(channel.submit(&b, MakeBufferChain(&pool, ping), 1));
    channel.detachOwner(&a);
    RP_REQUIRE(channel.queuedCommandCount() == 1);
    RequireEqual(ReadBytes(&peer, &input, ping.size()), ping);
    RP_REQUIRE(peer.writeAll(MakeBufferChain(&pool, "+B\r\n"), 2000).ok());
    WaitUntil([&] { return b.replies.size() == 1; });
    RP_REQUIRE(a.replies.empty());

    // Started requests keep their reply slots after the client leaves.
    channel.submit(&a, MakeBufferChain(&pool, ping), 1);
    channel.submit(&b, MakeBufferChain(&pool, ping), 1);
    RequireEqual(ReadBytes(&peer, &input, ping.size() * 2), ping + ping);
    channel.detachOwner(&a);
    b.on_reply = [&] { channel.detachOwner(&b); };
    RP_REQUIRE(peer.writeAll(MakeBufferChain(&pool, ":1\r\n:2\r\n"), 2000).ok());
    WaitUntil([&] { return b.replies.size() == 2; });
    RequireEqual(b.replies.back(), ":2\r\n");
    RP_REQUIRE(channel.queuedCommandCount() == 0);
    b.on_reply = {};

    // One short write can finish the first PING, enter the SET batch, and
    // leave TIME untouched. Only the untouched batch can be withdrawn.
    const std::string value(4 * 1024 * 1024, 'x');
    std::string large_request;
    redis::PackCommand({"SET", "k", value}, &large_request);
    // A single slice leaves room for the later requests in the same writev.
    BlockPool single_block(ping.size() + large_request.size());
    FakeSink withdrawn;
    channel.submit(&withdrawn, MakeBufferChain(&pool, ping), 1);
    channel.submit(&a, MakeBufferChain(&single_block, ping + large_request), 2);
    channel.submit(&withdrawn, MakeBufferChain(&pool, "*1\r\n$4\r\nTIME\r\n"), 1);
    channel.submit(&b, MakeBufferChain(&pool, ping), 1);
    RequireEqual(ReadBytes(&peer, &input, 2 * ping.size() + 1), ping + ping + "*");
    RP_REQUIRE(peer.writeAll(MakeBufferChain(&pool, "+FIRST\r\n+PONG\r\n"), 2000).ok());
    WaitUntil([&] { return a.replies.size() == 1; });
    channel.detachOwner(&a);
    channel.detachOwner(&withdrawn);
    RequireEqual(ReadBytes(&peer, &input, large_request.size() - 1),
                 std::string_view(large_request).substr(1));
    RequireEqual(ReadBytes(&peer, &input, ping.size()), ping);
    RP_REQUIRE(peer.writeAll(MakeBufferChain(&pool, "+OK\r\n+PONG\r\n"), 2000).ok());
    WaitUntil([&] { return b.replies.size() == 3; });
    RP_REQUIRE(a.replies.size() == 1);
    RequireEqual(a.replies.front(), "+PONG\r\n");
    RP_REQUIRE(withdrawn.replies.size() == 1);
    RequireEqual(withdrawn.replies.front(), "+FIRST\r\n");
    RequireEqual(b.replies.back(), "+PONG\r\n");
    RP_REQUIRE(channel.queuedCommandCount() == 0);

    // Reply limits follow the configured limits, including bulk > 1 MiB.
    channel.submit(&b, MakeBufferChain(&pool, ping), 1);
    ReadBytes(&peer, &input, ping.size());
    const std::string large_reply = "$1048577\r\n" + std::string(1048577, 'v') + "\r\n";
    RP_REQUIRE(peer.writeAll(MakeBufferChain(&pool, large_reply), 2000).ok());
    WaitUntil([&] { return b.replies.size() == 4; });
    RequireEqual(b.replies.back(), large_reply);

    // Two pending batches belonging to one owner fail exactly once.
    channel.submit(&a, MakeBufferChain(&pool, ping), 1);
    channel.submit(&a, MakeBufferChain(&pool, ping), 1);
    channel.submit(&b, MakeBufferChain(&pool, ping), 1);
    ReadBytes(&peer, &input, ping.size() * 3);
    RP_REQUIRE(peer.writeAll(MakeBufferChain(&pool, "$100\r\nold"), 2000).ok());
    peer.close();
    WaitUntil([&] { return a.failures != 0; });
    RP_REQUIRE(a.failures == 1);
    RP_REQUIRE(b.failures == 1);
    WaitUntil([&] { return channel.isHealthy(); });
    peer.reset(AcceptForTest(listener));
    channel.submit(&b, MakeBufferChain(&pool, ping), 1);
    RequireEqual(ReadBytes(&peer, &input, ping.size()), ping);
    RP_REQUIRE(peer.writeAll(MakeBufferChain(&pool, "+NEW\r\n"), 2000).ok());
    WaitUntil([&] { return b.replies.size() == 5; });
    RequireEqual(b.replies.back(), "+NEW\r\n");
    channel.submit(&a, MakeBufferChain(&pool, large_request), 1);
    channel.submit(&b, MakeBufferChain(&pool, ping), 1);
    RP_REQUIRE(peer.readSome(&input, 2000).ok());
    peer.close();
    WaitUntil([&] { return a.failures == 2 && b.failures == 2; });
    channel.stop();
    WaitUntil([&] { return channel.isStopped(); });
    close(listener);

    // Bug 1 regression: idle channel must survive past read_timeout_ms without
    // tearing down, a fresh request after idle must receive a full read_timeout_ms
    // window, and a genuine backend stall must still time out.
    {
      Config tcfg;
      tcfg.read_timeout_ms = 80;
      int tlistener = ListenForTest(&tcfg.redis);
      BackendChannel tchan(tcfg.redis, &pool);
      FakeSink sink;
      tchan.start(tcfg);
      WaitUntil([&] { return tchan.isHealthy(); });
      CoSocket tpeer(AcceptForTest(tlistener));
      IoBuffer tinput(&pool);

      // 1) Stay idle longer than read_timeout_ms (140ms > 80ms): must stay healthy
      //    on the same connection without disconnecting.
      co::co_poll(nullptr, 0, 140);
      RP_REQUIRE(tchan.isHealthy());

      // 2) After sitting idle 60ms (close to the 80ms timeout), submit a fresh
      //    request and reply 50ms later (well within 80ms of submission).
      co::co_poll(nullptr, 0, 60);
      RP_REQUIRE(tchan.submit(&sink, MakeBufferChain(&pool, ping), 1));
      RequireEqual(ReadBytes(&tpeer, &tinput, ping.size()), ping);
      co::co_poll(nullptr, 0, 50);
      RP_REQUIRE(tpeer.writeAll(MakeBufferChain(&pool, "+FRESH\r\n"), 2000).ok());
      WaitUntil([&] { return sink.replies.size() == 1 || sink.failures > 0; });
      RP_REQUIRE(sink.failures == 0);
      RequireEqual(sink.replies.back(), "+FRESH\r\n");

      // 3) Genuine backend stall must still time out and fail the pending sink.
      RP_REQUIRE(tchan.submit(&sink, MakeBufferChain(&pool, ping), 1));
      RequireEqual(ReadBytes(&tpeer, &tinput, ping.size()), ping);
      WaitUntil([&] { return sink.failures == 1; });

      tchan.stop();
      WaitUntil([&] { return tchan.isStopped(); });
      close(tlistener);
    }

    // Bug 3a regression: unterminated backend reply stream exceeding frame limits
    // must fail the backend connection rather than growing redis_in_ without bound.
    {
      Config fcfg;
      fcfg.max_request_bytes = 64;
      fcfg.max_bulk_bytes = 64;
      fcfg.max_client_output_bytes = 64;
      int flistener = ListenForTest(&fcfg.redis);
      BackendChannel fchan(fcfg.redis, &pool);
      FakeSink fsink;
      fchan.start(fcfg);
      WaitUntil([&] { return fchan.isHealthy(); });
      CoSocket fpeer(AcceptForTest(flistener));
      IoBuffer finput(&pool);

      RP_REQUIRE(fchan.submit(&fsink, MakeBufferChain(&pool, ping), 1));
      RequireEqual(ReadBytes(&fpeer, &finput, ping.size()), ping);
      const std::string unterminated = "+" + std::string(256, 'A');
      RP_REQUIRE(fpeer.writeAll(MakeBufferChain(&pool, unterminated), 2000).ok());
      WaitUntil([&] { return fsink.failures == 1; });

      fchan.stop();
      WaitUntil([&] { return fchan.isStopped(); });
      close(flistener);
    }
  });
  std::cout << "backend_channel_test passed\n";
}
