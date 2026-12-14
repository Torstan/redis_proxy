#include "redis_proxy/command_rules.h"

#include <algorithm>
#include <cctype>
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

std::string CommandRules::normalize(std::string_view command) {
  std::string out(command);
  std::transform(out.begin(), out.end(), out.begin(),
                 [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
  return out;
}

void CommandRules::insertFast(const std::string& upper, const CommandRule& rule) {
  if (upper.empty() || upper.size() > kFastKeyMax) return;
  char buf[kFastKeyMax] = {};
  const uint32_t h = HashUpperAscii(upper, buf);
  std::size_t idx = h & (kFastTableSize - 1);
  for (std::size_t probe = 0; probe < kFastTableSize; ++probe) {
    FastSlot& slot = fast_table_[idx];
    if (slot.len == 0 ||
        (slot.len == upper.size() && std::memcmp(slot.name, buf, upper.size()) == 0)) {
      std::memcpy(slot.name, buf, upper.size());
      slot.len = static_cast<uint8_t>(upper.size());
      slot.rule = rule;
      return;
    }
    idx = (idx + 1) & (kFastTableSize - 1);
  }
  fast_overflow_ = true;
}

void CommandRules::allow(std::string_view command, std::size_t min_argc, std::size_t max_argc,
                         bool read, bool write) {
  const std::string upper = normalize(command);
  const CommandRule rule{true, min_argc, max_argc, read, write, false};
  rules_[upper] = rule;
  insertFast(upper, rule);
}

void CommandRules::deny(std::string_view command) {
  const std::string upper = normalize(command);
  const CommandRule rule{false, 0, 0, false, false, true};
  rules_[upper] = rule;
  insertFast(upper, rule);
}

CommandRules CommandRules::Default() {
  CommandRules rules;

  // String commands
  rules.allow("PING", 1, 2, true, false);
  rules.allow("GET", 2, 2, true, false);
  rules.allow("MGET", 2, kMaxArgc, true, false);
  rules.allow("SET", 3, kMaxArgc, false, true);
  rules.allow("MSET", 3, kMaxArgc, false, true);
  rules.allow("MSETNX", 3, kMaxArgc, false, true);
  rules.allow("GETSET", 3, 3, false, true);
  rules.allow("SETNX", 3, 3, false, true);
  rules.allow("SETEX", 4, 4, false, true);
  rules.allow("PSETEX", 4, 4, false, true);
  rules.allow("GETEX", 2, kMaxArgc, true, false);
  rules.allow("GETDEL", 2, 2, false, true);
  rules.allow("APPEND", 3, 3, false, true);
  rules.allow("STRLEN", 2, 2, true, false);
  rules.allow("GETRANGE", 4, 4, true, false);
  rules.allow("SETRANGE", 4, 4, false, true);
  rules.allow("INCR", 2, 2, false, true);
  rules.allow("DECR", 2, 2, false, true);
  rules.allow("INCRBY", 3, 3, false, true);
  rules.allow("DECRBY", 3, 3, false, true);
  rules.allow("INCRBYFLOAT", 3, 3, false, true);

  // Set commands
  rules.allow("SADD", 3, kMaxArgc, false, true);
  rules.allow("SREM", 3, kMaxArgc, false, true);
  rules.allow("SMEMBERS", 2, 2, true, false);
  rules.allow("SISMEMBER", 3, 3, true, false);
  rules.allow("SMISMEMBER", 3, kMaxArgc, true, false);
  rules.allow("SCARD", 2, 2, true, false);
  rules.allow("SPOP", 2, 3, false, true);
  rules.allow("SRANDMEMBER", 2, 3, true, false);
  rules.allow("SMOVE", 4, 4, false, true);
  rules.allow("SINTER", 2, kMaxArgc, true, false);
  rules.allow("SINTERSTORE", 3, kMaxArgc, false, true);
  rules.allow("SUNION", 2, kMaxArgc, true, false);
  rules.allow("SUNIONSTORE", 3, kMaxArgc, false, true);
  rules.allow("SDIFF", 2, kMaxArgc, true, false);
  rules.allow("SDIFFSTORE", 3, kMaxArgc, false, true);

  // List commands
  rules.allow("LPUSH", 3, kMaxArgc, false, true);
  rules.allow("RPUSH", 3, kMaxArgc, false, true);
  rules.allow("LPUSHX", 3, kMaxArgc, false, true);
  rules.allow("RPUSHX", 3, kMaxArgc, false, true);
  rules.allow("LPOP", 2, 3, false, true);
  rules.allow("RPOP", 2, 3, false, true);
  rules.allow("LLEN", 2, 2, true, false);
  rules.allow("LRANGE", 4, 4, true, false);
  rules.allow("LINDEX", 3, 3, true, false);
  rules.allow("LSET", 4, 4, false, true);
  rules.allow("LINSERT", 5, 5, false, true);
  rules.allow("LREM", 4, 4, false, true);
  rules.allow("LTRIM", 4, 4, false, true);
  rules.allow("LPOS", 3, kMaxArgc, true, false);
  rules.allow("LMOVE", 5, 5, false, true);
  rules.allow("RPOPLPUSH", 3, 3, false, true);

  // Hash commands
  rules.allow("HSET", 4, kMaxArgc, false, true);
  rules.allow("HGET", 3, 3, true, false);
  rules.allow("HMSET", 4, kMaxArgc, false, true);
  rules.allow("HMGET", 3, kMaxArgc, true, false);
  rules.allow("HGETALL", 2, 2, true, false);
  rules.allow("HDEL", 3, kMaxArgc, false, true);
  rules.allow("HEXISTS", 3, 3, true, false);
  rules.allow("HKEYS", 2, 2, true, false);
  rules.allow("HVALS", 2, 2, true, false);
  rules.allow("HLEN", 2, 2, true, false);
  rules.allow("HINCRBY", 4, 4, false, true);
  rules.allow("HINCRBYFLOAT", 4, 4, false, true);
  rules.allow("HSETNX", 4, 4, false, true);
  rules.allow("HSTRLEN", 3, 3, true, false);
  rules.allow("HRANDFIELD", 2, 4, true, false);

  // Sorted Set commands
  rules.allow("ZADD", 4, kMaxArgc, false, true);
  rules.allow("ZREM", 3, kMaxArgc, false, true);
  rules.allow("ZSCORE", 3, 3, true, false);
  rules.allow("ZMSCORE", 3, kMaxArgc, true, false);
  rules.allow("ZINCRBY", 4, 4, false, true);
  rules.allow("ZCARD", 2, 2, true, false);
  rules.allow("ZCOUNT", 4, 4, true, false);
  rules.allow("ZLEXCOUNT", 4, 4, true, false);
  rules.allow("ZRANGE", 4, kMaxArgc, true, false);
  rules.allow("ZREVRANGE", 4, kMaxArgc, true, false);
  rules.allow("ZRANGEBYSCORE", 4, kMaxArgc, true, false);
  rules.allow("ZREVRANGEBYSCORE", 4, kMaxArgc, true, false);
  rules.allow("ZRANGEBYLEX", 4, kMaxArgc, true, false);
  rules.allow("ZREVRANGEBYLEX", 4, kMaxArgc, true, false);
  rules.allow("ZRANGESTORE", 5, kMaxArgc, false, true);
  rules.allow("ZRANK", 3, 3, true, false);
  rules.allow("ZREVRANK", 3, 3, true, false);
  rules.allow("ZREMRANGEBYRANK", 4, 4, false, true);
  rules.allow("ZREMRANGEBYSCORE", 4, 4, false, true);
  rules.allow("ZREMRANGEBYLEX", 4, 4, false, true);
  rules.allow("ZPOPMIN", 2, 3, false, true);
  rules.allow("ZPOPMAX", 2, 3, false, true);
  rules.allow("ZINTER", 3, kMaxArgc, true, false);
  rules.allow("ZINTERSTORE", 3, kMaxArgc, false, true);
  rules.allow("ZUNION", 3, kMaxArgc, true, false);
  rules.allow("ZUNIONSTORE", 3, kMaxArgc, false, true);
  rules.allow("ZDIFF", 3, kMaxArgc, true, false);
  rules.allow("ZDIFFSTORE", 3, kMaxArgc, false, true);
  rules.allow("ZRANDMEMBER", 2, 4, true, false);

  // Generic commands (already have: PING, DEL, EXISTS, EXPIRE, TTL)
  rules.allow("EXPIREAT", 3, 4, false, true);
  rules.allow("PTTL", 2, 2, true, false);
  rules.allow("PERSIST", 2, 2, false, true);
  rules.allow("TYPE", 2, 2, true, false);
  rules.allow("RENAME", 3, 3, false, true);
  rules.allow("RENAMENX", 3, 3, false, true);
  rules.allow("UNLINK", 2, kMaxArgc, false, true);
  rules.allow("TOUCH", 2, kMaxArgc, false, true);

  rules.allow("DEL", 2, kMaxArgc, false, true);
  rules.allow("EXISTS", 2, kMaxArgc, true, false);
  rules.allow("EXPIRE", 3, 4, false, true);
  rules.allow("TTL", 2, 2, true, false);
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
  if (!fast_overflow_ && !command.empty() && command.size() <= kFastKeyMax) {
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
  } else {
    const auto it = rules_.find(normalize(command));
    if (it != rules_.end()) found = &it->second;
  }
  if (!found) {
    return Status::ProtocolError("ERR proxy rejected unknown command");
  }
  const CommandRule& rule = *found;
  if (!rule.allowed || rule.dangerous) {
    return Status::ProtocolError("ERR proxy rejected command");
  }
  if (argc < rule.min_argc || argc > rule.max_argc) {
    return Status::ProtocolError("ERR wrong number of arguments");
  }
  return Status::Ok();
}

void CommandRules::setRuleForTest(std::string_view command, const CommandRule& rule) {
  const std::string upper = normalize(command);
  rules_[upper] = rule;
  insertFast(upper, rule);
}

}  // namespace redis_proxy
