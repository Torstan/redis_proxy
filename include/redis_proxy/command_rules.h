#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>

#include "redis_proxy/status.h"

namespace redis_proxy {

struct CommandRule {
  bool allowed = false;
  std::size_t min_argc = 0;
  std::size_t max_argc = 0;
};

class CommandRules {
 public:
  static CommandRules Default();

  Status validate(std::string_view command, std::size_t argc) const;
  void setRuleForTest(std::string_view command, const CommandRule& rule);

 private:
  static constexpr std::size_t kFastKeyMax = 24;
  static constexpr std::size_t kFastTableSize = 512;

  struct FastSlot {
    char name[kFastKeyMax] = {};
    uint8_t len = 0;
    CommandRule rule;
  };

  std::array<FastSlot, kFastTableSize> fast_table_{};

  void insert(std::string_view command, const CommandRule& rule);
  void allow(std::string_view command, std::size_t min_argc, std::size_t max_argc);
  void deny(std::string_view command);
};

}  // namespace redis_proxy
