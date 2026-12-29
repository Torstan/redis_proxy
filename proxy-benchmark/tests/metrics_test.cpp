#include "metrics.h"

#include <limits>
#include <thread>
#include <vector>

#include "test_common.h"

using namespace std::chrono_literals;
using namespace benchmark;

int main() {
  const Time start{};
  TokenBucket bucket(10000, start);
  RP_REQUIRE(bucket.acquire(start + 1ms, 10).available == 10);
  auto late = bucket.acquire(start + 21ms, 100);
  RP_REQUIRE(late.available == 50 && late.dropped == 150);
  RP_REQUIRE(bucket.acquire(start + 21ms, 1).available == 0);
  TokenBucket slow(3, start);
  RP_REQUIRE(slow.nextArrival() == start + 333333334ns);
  RP_REQUIRE(slow.acquire(start + 300ms, 1).available == 0);
  RP_REQUIRE(slow.acquire(start + 334ms, 1).available == 1);
  RP_REQUIRE(slow.nextArrival() == start + 666666667ns);
  RP_REQUIRE(slow.acquire(start + 1s, 1).dropped == 1);
  RP_REQUIRE(slow.planned() == 3);
  TokenBucket rounded(3, start);
  RP_REQUIRE(rounded.acquire(start + 340ms, 0).dropped == 0);
  auto last = rounded.acquire(start + 340ms, 1);
  RP_REQUIRE(last.available == 1 && last.dropped == 0);

  TokenBucket shared(1000, start);
  std::vector<Grant> claims(8);
  std::vector<std::thread> claimants;
  claimants.reserve(claims.size());
  std::atomic<bool> go{false};
  for (auto& claim : claims) {
    claimants.emplace_back([&shared, &start, &go, &claim] {
      while (!go.load()) std::this_thread::yield();
      claim = shared.acquire(start + 20ms, 2);
    });
  }
  go = true;
  for (auto& thread : claimants) thread.join();
  Count taken = 0, dropped = 0;
  for (auto claim : claims) {
    RP_REQUIRE(claim.available <= 2);
    taken += claim.available;
    dropped += claim.dropped;
  }
  RP_REQUIRE(taken == 5 && dropped == 15 && shared.planned() == 20);
  auto stale = shared.acquire(start + 10ms, 2);
  RP_REQUIRE(stale.available == 0 && stale.dropped == 0);
  RP_REQUIRE(shared.acquire(start + 21ms, 1).available == 1);
  RP_REQUIRE(shared.discardThrough(start + 23ms) == 2);
  RP_REQUIRE(shared.discardThrough(start + 23ms) == 0);

  // Verify 64-bit fast path and 128-bit fallback agree at the overflow boundary.
  constexpr Count kFastCeiling = std::numeric_limits<Count>::max() / 1000000000ULL;
  for (Count rate : {kFastCeiling, kFastCeiling + 1}) {
    TokenBucket hi(rate, start);
    const auto delta = 2s + 345678901ns;
    const Count expected = static_cast<Count>(
        static_cast<__uint128_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(delta).count()) *
        rate / 1000000000ULL);
    RP_REQUIRE(hi.discardThrough(start + delta) == expected);
  }

  Reports reports;
  Timeline a(reports), b(reports);
  a.start(start);
  b.start(start);
  for (int i = 0; i < 500; ++i) a.finish(start + 900ms, start + 900ms - 10us, Outcome::Success);
  for (int i = 0; i < 490; ++i) b.finish(start + 900ms, start + 900ms - 20us, Outcome::Success);
  for (int i = 0; i < 9; ++i) a.finish(start + 901ms, start + 900ms, Outcome::Success);
  b.finish(start + 999ms, start + 989ms, Outcome::ReplyError);
  a.finish(start + 1s, start + 995ms, Outcome::Success);
  b.advance(start + 1s);
  Window w;
  RP_REQUIRE(reports.take(0, 2, w));
  RP_REQUIRE(w.latency.count() == 1000 && w.failures.reply == 1);
  RP_REQUIRE(w.latency.percentileNs(5000) >= 10000 && w.latency.percentileNs(5000) <= 10128);
  RP_REQUIRE(w.latency.percentileNs(9900) >= 20000 && w.latency.percentileNs(9900) <= 20256);
  RP_REQUIRE(w.latency.percentileNs(9990) >= 1000000 && w.latency.percentileNs(9990) <= 1010000);
  RP_REQUIRE(w.latency.percentileNs(9999) == 10000000);
  RP_REQUIRE(w.latency.maximumNs() == 10000000 && w.latency.averageNs() == 33800.0);
  a.close(start + 1100ms);
  b.close(start + 1100ms);
  RP_REQUIRE(reports.take(1, 2, w));
  RP_REQUIRE(w.latency.count() == 1 && w.latency.maximumNs() == 5000000);

  // Nanosecond precision (<256ns exact) and p9999 (1 in 10,000) accuracy.
  {
    Histogram ns_hist;
    for (int i = 0; i < 9999; ++i) ns_hist.add(std::chrono::nanoseconds(123));
    ns_hist.add(std::chrono::nanoseconds(98765));
    RP_REQUIRE(ns_hist.count() == 10000);
    RP_REQUIRE(ns_hist.percentileNs(5000) == 123);
    RP_REQUIRE(ns_hist.percentileNs(9900) == 123);
    RP_REQUIRE(ns_hist.percentileNs(9990) == 123);
    RP_REQUIRE(ns_hist.percentileNs(9999) == 123);
    RP_REQUIRE(ns_hist.percentileNs(10000) == 98765);
    RP_REQUIRE(ns_hist.maximumNs() == 98765);

    // 10,000 samples: with 2 tail samples, rank 9999 hits 50000 ns and max hits 80000 ns.
    Histogram tail_hist;
    for (int i = 0; i < 9998; ++i) tail_hist.add(std::chrono::nanoseconds(100));
    tail_hist.add(std::chrono::nanoseconds(50000));
    tail_hist.add(std::chrono::nanoseconds(80000));
    RP_REQUIRE(tail_hist.percentileNs(9990) == 100);
    RP_REQUIRE(tail_hist.percentileNs(9999) >= 50000 && tail_hist.percentileNs(9999) <= 50500);
    RP_REQUIRE(tail_hist.maximumNs() == 80000);

    // Reset clears active buckets cleanly for reuse.
    tail_hist.reset();
    RP_REQUIRE(tail_hist.count() == 0);
    RP_REQUIRE(tail_hist.maximumNs() == 0);
    tail_hist.add(std::chrono::nanoseconds(42));
    RP_REQUIRE(tail_hist.count() == 1);
    RP_REQUIRE(tail_hist.percentileNs(5000) == 42);
    RP_REQUIRE(tail_hist.maximumNs() == 42);
  }

  // F2 regression: TokenBucket::arrivals must saturate rather than wrap uint64_t.
  {
    constexpr Count kNearMax = std::numeric_limits<Count>::max() - 7;
    TokenBucket sat1(kNearMax, start);
    TokenBucket sat2(kNearMax, start);
    const Count a1 = sat1.discardThrough(start + 999ms);
    const Count a2 = sat2.discardThrough(start + 1038ms);
    RP_REQUIRE(a2 >= a1);
    RP_REQUIRE(a2 == std::numeric_limits<Count>::max());
  }

  // F3 & F4 regressions: negative latencies clamp to 0; percentile(0) returns min bucket.
  {
    Histogram neg;
    neg.add(-5000ns);
    RP_REQUIRE(neg.count() == 1);
    RP_REQUIRE(neg.maximumNs() == 0);
    RP_REQUIRE(neg.averageNs() == 0.0);

    Histogram pos;
    pos.add(500us);
    RP_REQUIRE(pos.percentileNs(0) >= 500000 && pos.percentileNs(0) <= pos.maximumNs());
  }

  return 0;
}
