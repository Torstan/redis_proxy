#pragma once

#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>
#include <utility>

#define RP_REQUIRE(expr)                                                                      \
  do {                                                                                        \
    if (!(expr)) {                                                                            \
      std::cerr << "require failed: " #expr << " at " << __FILE__ << ":" << __LINE__ << "\n"; \
      std::exit(1);                                                                           \
    }                                                                                         \
  } while (0)

inline void RequireEqual(std::string_view actual, std::string_view expected) {
  if (actual != expected) {
    std::cerr << "expected [" << expected << "], got [" << actual << "]\n";
    std::exit(1);
  }
}

template <typename BufferChainLike>
inline std::string ChainToString(const BufferChainLike& chain) {
  std::string out;
  out.reserve(chain.size());
  const std::size_t count = chain.sliceCount();
  for (std::size_t i = 0; i < count; ++i) {
    const auto& slice = chain.sliceAt(i);
    if (!slice.empty()) {
      out.append(slice.data(), slice.size());
    }
  }
  return out;
}
