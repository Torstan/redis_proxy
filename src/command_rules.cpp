#include "redis_proxy/command_rules.h"

#include <cstdlib>
#include <cstring>
#include <limits>

namespace redis_proxy {
namespace {
constexpr std::size_t kMaxArgc = std::numeric_limits<std::size_t>::max();

uint32_t HashUpperAscii(std::string_view command, char* out) noexcept {
  uint32_t h = 2166136261u;
  for (std::size_t i = 0; i < command.size(); ++i) {
    unsigned char c = static_cast<unsigned char>(command[i]);
    if (c >= 'a' && c <= 'z') c = static_cast<unsigned char>(c - ('a' - 'A'));
    out[i] = static_cast<char>(c);
    h ^= c;
    h *= 16777619u;
  }
  return h;
}
}  // namespace

void CommandRules::insert(std::string_view command, const CommandRule& rule) {
  if (command.empty() || command.size() > kFastKeyMax) std::abort();
  char buf[kFastKeyMax] = {};
  const uint32_t h = HashUpperAscii(command, buf);
  std::size_t idx = h & (kFastTableSize - 1);
  for (std::size_t probe = 0; probe < kFastTableSize; ++probe) {
    FastSlot& slot = fast_table_[idx];
    if (slot.len == 0 ||
        (slot.len == command.size() && std::memcmp(slot.name, buf, command.size()) == 0)) {
      std::memcpy(slot.name, buf, command.size());
      slot.len = static_cast<uint8_t>(command.size());
      slot.rule = rule;
      return;
    }
    idx = (idx + 1) & (kFastTableSize - 1);
  }
  std::abort();
}

void CommandRules::allow(std::string_view command, std::size_t min_argc, std::size_t max_argc) {
  insert(command, CommandRule{true, min_argc, max_argc});
}

void CommandRules::deny(std::string_view command) { insert(command, CommandRule{false, 0, 0}); }

CommandRules CommandRules::Default() {
  CommandRules rules;

  // String commands
  rules.allow("PING", 1, 2);
  rules.allow("GET", 2, 2);
  rules.allow("MGET", 2, kMaxArgc);
  rules.allow("SET", 3, kMaxArgc);
  rules.allow("MSET", 3, kMaxArgc);
  rules.allow("MSETNX", 3, kMaxArgc);
  rules.allow("GETSET", 3, 3);
  rules.allow("SETNX", 3, 3);
  rules.allow("SETEX", 4, 4);
  rules.allow("PSETEX", 4, 4);
  rules.allow("GETEX", 2, kMaxArgc);
  rules.allow("GETDEL", 2, 2);
  rules.allow("APPEND", 3, 3);
  rules.allow("STRLEN", 2, 2);
  rules.allow("GETRANGE", 4, 4);
  rules.allow("SETRANGE", 4, 4);
  rules.allow("INCR", 2, 2);
  rules.allow("DECR", 2, 2);
  rules.allow("INCRBY", 3, 3);
  rules.allow("DECRBY", 3, 3);
  rules.allow("INCRBYFLOAT", 3, 3);

  // Set commands
  rules.allow("SADD", 3, kMaxArgc);
  rules.allow("SREM", 3, kMaxArgc);
  rules.allow("SMEMBERS", 2, 2);
  rules.allow("SISMEMBER", 3, 3);
  rules.allow("SMISMEMBER", 3, kMaxArgc);
  rules.allow("SCARD", 2, 2);
  rules.allow("SPOP", 2, 3);
  rules.allow("SRANDMEMBER", 2, 3);
  rules.allow("SMOVE", 4, 4);
  rules.allow("SINTER", 2, kMaxArgc);
  rules.allow("SINTERSTORE", 3, kMaxArgc);
  rules.allow("SUNION", 2, kMaxArgc);
  rules.allow("SUNIONSTORE", 3, kMaxArgc);
  rules.allow("SDIFF", 2, kMaxArgc);
  rules.allow("SDIFFSTORE", 3, kMaxArgc);

  // List commands
  rules.allow("LPUSH", 3, kMaxArgc);
  rules.allow("RPUSH", 3, kMaxArgc);
  rules.allow("LPUSHX", 3, kMaxArgc);
  rules.allow("RPUSHX", 3, kMaxArgc);
  rules.allow("LPOP", 2, 3);
  rules.allow("RPOP", 2, 3);
  rules.allow("LLEN", 2, 2);
  rules.allow("LRANGE", 4, 4);
  rules.allow("LINDEX", 3, 3);
  rules.allow("LSET", 4, 4);
  rules.allow("LINSERT", 5, 5);
  rules.allow("LREM", 4, 4);
  rules.allow("LTRIM", 4, 4);
  rules.allow("LPOS", 3, kMaxArgc);
  rules.allow("LMOVE", 5, 5);
  rules.allow("RPOPLPUSH", 3, 3);

  // Hash commands
  rules.allow("HSET", 4, kMaxArgc);
  rules.allow("HGET", 3, 3);
  rules.allow("HMSET", 4, kMaxArgc);
  rules.allow("HMGET", 3, kMaxArgc);
  rules.allow("HGETALL", 2, 2);
  rules.allow("HDEL", 3, kMaxArgc);
  rules.allow("HEXISTS", 3, 3);
  rules.allow("HKEYS", 2, 2);
  rules.allow("HVALS", 2, 2);
  rules.allow("HLEN", 2, 2);
  rules.allow("HINCRBY", 4, 4);
  rules.allow("HINCRBYFLOAT", 4, 4);
  rules.allow("HSETNX", 4, 4);
  rules.allow("HSTRLEN", 3, 3);
  rules.allow("HRANDFIELD", 2, 4);

  // Sorted Set commands
  rules.allow("ZADD", 4, kMaxArgc);
  rules.allow("ZREM", 3, kMaxArgc);
  rules.allow("ZSCORE", 3, 3);
  rules.allow("ZMSCORE", 3, kMaxArgc);
  rules.allow("ZINCRBY", 4, 4);
  rules.allow("ZCARD", 2, 2);
  rules.allow("ZCOUNT", 4, 4);
  rules.allow("ZLEXCOUNT", 4, 4);
  rules.allow("ZRANGE", 4, kMaxArgc);
  rules.allow("ZREVRANGE", 4, kMaxArgc);
  rules.allow("ZRANGEBYSCORE", 4, kMaxArgc);
  rules.allow("ZREVRANGEBYSCORE", 4, kMaxArgc);
  rules.allow("ZRANGEBYLEX", 4, kMaxArgc);
  rules.allow("ZREVRANGEBYLEX", 4, kMaxArgc);
  rules.allow("ZRANGESTORE", 5, kMaxArgc);
  rules.allow("ZRANK", 3, 3);
  rules.allow("ZREVRANK", 3, 3);
  rules.allow("ZREMRANGEBYRANK", 4, 4);
  rules.allow("ZREMRANGEBYSCORE", 4, 4);
  rules.allow("ZREMRANGEBYLEX", 4, 4);
  rules.allow("ZPOPMIN", 2, 3);
  rules.allow("ZPOPMAX", 2, 3);
  rules.allow("ZINTER", 3, kMaxArgc);
  rules.allow("ZINTERSTORE", 3, kMaxArgc);
  rules.allow("ZUNION", 3, kMaxArgc);
  rules.allow("ZUNIONSTORE", 3, kMaxArgc);
  rules.allow("ZDIFF", 3, kMaxArgc);
  rules.allow("ZDIFFSTORE", 3, kMaxArgc);
  rules.allow("ZRANDMEMBER", 2, 4);

  // Generic commands
  rules.allow("EXPIREAT", 3, 4);
  rules.allow("PTTL", 2, 2);
  rules.allow("PERSIST", 2, 2);
  rules.allow("TYPE", 2, 2);
  rules.allow("RENAME", 3, 3);
  rules.allow("RENAMENX", 3, 3);
  rules.allow("UNLINK", 2, kMaxArgc);
  rules.allow("TOUCH", 2, kMaxArgc);
  rules.allow("DEL", 2, kMaxArgc);
  rules.allow("EXISTS", 2, kMaxArgc);
  rules.allow("EXPIRE", 3, 4);
  rules.allow("TTL", 2, 2);

  const char* denied[] = {// Auth/Session
                          "AUTH", "SELECT", "CLIENT", "HELLO",
                          // Transaction
                          "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH",
                          // Pub/Sub
                          "SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE",
                          "SUNSUBSCRIBE", "PUBLISH", "PUBSUB", "SPUBLISH",
                          // Blocking operations
                          "BLPOP", "BRPOP", "BLMOVE", "BLMPOP", "BZPOPMIN", "BZPOPMAX", "BZMPOP",
                          "BRPOPLPUSH", "XREAD", "XREADGROUP",
                          // Admin/Dangerous
                          "DEBUG", "MODULE", "CONFIG", "SHUTDOWN", "SAVE", "BGSAVE", "BGREWRITEAOF",
                          "FLUSHDB", "FLUSHALL", "KEYS", "SCAN",
                          // Script
                          "SCRIPT", "EVAL", "EVALSHA", "FUNCTION",
                          // Cluster/Replication
                          "ACL", "MONITOR", "SYNC", "PSYNC"};
  for (const char* command : denied) {
    rules.deny(command);
  }
  return rules;
}

Status CommandRules::validate(std::string_view command, std::size_t argc) const {
  const CommandRule* found = nullptr;
  if (!command.empty() && command.size() <= kFastKeyMax) {
    char buf[kFastKeyMax] = {};
    const uint32_t h = HashUpperAscii(command, buf);
    std::size_t idx = h & (kFastTableSize - 1);
    for (std::size_t probe = 0; probe < kFastTableSize; ++probe) {
      const FastSlot& slot = fast_table_[idx];
      if (slot.len == 0) break;
      if (slot.len == command.size() && std::memcmp(slot.name, buf, command.size()) == 0) {
        found = &slot.rule;
        break;
      }
      idx = (idx + 1) & (kFastTableSize - 1);
    }
  }
  if (!found) {
    return Status::ProtocolError("ERR proxy rejected unknown command");
  }
  if (!found->allowed) {
    return Status::ProtocolError("ERR proxy rejected command");
  }
  if (argc < found->min_argc || argc > found->max_argc) {
    return Status::ProtocolError("ERR wrong number of arguments");
  }
  return Status::Ok();
}

void CommandRules::setRuleForTest(std::string_view command, const CommandRule& rule) {
  insert(command, rule);
}

}  // namespace redis_proxy
