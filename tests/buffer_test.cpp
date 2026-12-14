#include "redis_proxy/buffer.h"

#include <cstring>
#include <iostream>

#include "test_common.h"

int main() {
  redis_proxy::BlockPool pool(16);
  redis_proxy::BufferBlock* block = pool.acquire();
  RP_REQUIRE(block->refcount() == 1);
  std::memcpy(block->writePtr(), "abcdef", 6);
  block->advanceEnd(6);

  {
    redis_proxy::BufferChain chain;
    chain.append(redis_proxy::BufferSlice::retain(block, 1, 3));
    RP_REQUIRE(block->refcount() == 2);
    RP_REQUIRE(chain.size() == 3);
    std::string copied = chain.toStringForTest();
    RequireEqual(copied, "bcd");

    redis_proxy::BufferChain moved = std::move(chain);
    RP_REQUIRE(moved.size() == 3);
    RP_REQUIRE(block->refcount() == 2);
  }

  RP_REQUIRE(block->refcount() == 1);
  block->release();
  RP_REQUIRE(pool.freeCountForTest() == 1);

  redis_proxy::IoBuffer input(&pool);
  input.append("abc");
  input.append("def");
  RP_REQUIRE(input.readableBytes() == 6);
  RequireEqual(input.readableView(), "abcdef");
  input.consume(4);
  RP_REQUIRE(input.readableBytes() == 2);
  RequireEqual(input.readableView(), "ef");

  redis_proxy::BufferChain left = redis_proxy::MakeBufferChain(&pool, "+PONG\r\n");
  redis_proxy::BufferChain right = redis_proxy::MakeBufferChain(&pool, ":1\r\n");
  left.appendChain(std::move(right));
  RequireEqual(left.toStringForTest(), "+PONG\r\n:1\r\n");
  // Intentionally verify moved-from BufferChain leaves itself empty.
  RP_REQUIRE(right.empty());  // NOLINT(bugprone-use-after-move)

  {
    redis_proxy::BlockPool recycled(16);
    redis_proxy::BufferChain retained;
    {
      redis_proxy::IoBuffer abandoned(&recycled);
      abandoned.append(std::string(40, 'x'));
      retained = abandoned.slicePrefix(8);
    }
    RP_REQUIRE(recycled.freeCountForTest() == 2);
    RequireEqual(retained.toStringForTest(), std::string(8, 'x'));
    retained = {};
    RP_REQUIRE(recycled.freeCountForTest() == 3);

    auto large = redis_proxy::MakeBufferChain(&recycled, std::string(100, 'y'));
    RequireEqual(large.toStringForTest(), std::string(100, 'y'));
    auto moved = std::move(large);
    RP_REQUIRE(large.empty());  // NOLINT(bugprone-use-after-move)
    RP_REQUIRE(moved.size() == 100);
    RP_REQUIRE(redis_proxy::MakeBufferChain(&recycled, "").empty());
  }

  redis_proxy::IoBuffer cached(&pool);
  cached.append("abcdefghijklmnopqrstuvwxyz0123456789");
  RequireEqual(cached.readableView(), "abcdefghijklmnopqrstuvwxyz0123456789");
  cached.consume(5);
  RequireEqual(cached.readableView(), "fghijklmnopqrstuvwxyz0123456789");
  auto prefix = cached.slicePrefix(15);
  RequireEqual(prefix.toStringForTest(), "fghijklmnopqrst");
  cached.append("ABC");
  RequireEqual(cached.readableView(), "uvwxyz0123456789ABC");
  cached.clear();
  RequireEqual(prefix.toStringForTest(), "fghijklmnopqrst");
  RP_REQUIRE(cached.readableView().empty());

  // Empty BufferSlice must not dereference a null block pointer.
  redis_proxy::BufferSlice empty_slice;
  RP_REQUIRE(empty_slice.data() == nullptr);
  RP_REQUIRE(empty_slice.empty());
  redis_proxy::BufferChain empty_chain;
  empty_chain.append(empty_slice);
  RequireEqual(empty_chain.toStringForTest(), "");

  // BlockPool must bound retained free blocks to avoid permanent RSS pinning.
  {
    redis_proxy::BlockPool bounded(16);
    std::vector<redis_proxy::BufferBlock*> blocks;
    blocks.reserve(300);
    for (int i = 0; i < 300; ++i) blocks.push_back(bounded.acquire());
    for (auto* b : blocks) b->release();
    RP_REQUIRE(bounded.freeCountForTest() <= 256);
  }

  // Incremental multi-block reads/consumes preserve exact bytes.
  {
    redis_proxy::BlockPool stream_pool(32);
    redis_proxy::IoBuffer stream(&stream_pool);
    std::string expected;
    for (int i = 0; i < 64; ++i) {
      std::string chunk(20, static_cast<char>('a' + (i % 26)));
      stream.append(chunk);
      expected += chunk;
      RequireEqual(stream.readableView(), expected);
      if (i % 3 == 0) {
        auto sliced = stream.slicePrefix(7);
        RequireEqual(sliced.toStringForTest(), expected.substr(0, 7));
        expected.erase(0, 7);
        RequireEqual(stream.readableView(), expected);
      }
    }
    stream.consume(expected.size());
    RP_REQUIRE(stream.readableView().empty());
  }

  // BufferChain inline (<=2) and overflow (>2) slices preserve exact content across moves.
  {
    redis_proxy::BlockPool chain_pool(8);
    redis_proxy::BufferChain c1 = redis_proxy::MakeBufferChain(&chain_pool, "12345678abcdefghXYZ");
    RP_REQUIRE(c1.sliceCount() == 3);
    RequireEqual(c1.toStringForTest(), "12345678abcdefghXYZ");
    redis_proxy::BufferChain c2 = redis_proxy::MakeBufferChain(&chain_pool, "ok");
    RP_REQUIRE(c2.sliceCount() == 1);
    c2 = std::move(c1);
    RP_REQUIRE(c1.empty() && c1.sliceCount() == 0);  // NOLINT(bugprone-use-after-move)
    RP_REQUIRE(c2.sliceCount() == 3);
    RequireEqual(c2.toStringForTest(), "12345678abcdefghXYZ");
    redis_proxy::BufferChain c3 = redis_proxy::MakeBufferChain(&chain_pool, "a");
    c2 = std::move(c3);
    RP_REQUIRE(c2.sliceCount() == 1);
    RequireEqual(c2.toStringForTest(), "a");
  }

  // IoBuffer reuses a single hot block in-place when refcount == 1.
  {
    redis_proxy::BlockPool hot_pool(8192);
    redis_proxy::IoBuffer hot(&hot_pool);
    hot.append("hello");
    hot.consume(5);
    RP_REQUIRE(hot.readableBytes() == 0);
    std::size_t writable = 0;
    hot.reserveWritable(&writable);
    RP_REQUIRE(writable == 8192);
    RP_REQUIRE(hot_pool.freeCountForTest() == 0);
  }

  std::cout << "buffer_test passed\n";
  return 0;
}
