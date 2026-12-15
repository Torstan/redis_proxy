#include "conn_util/fd_notifier.h"

#include <poll.h>

#include "conn_util/status.h"
#include "test_common.h"

int main() {
  conn_util::FdNotifier notifier;
  RP_REQUIRE(notifier.valid());
  RP_REQUIRE(notifier.readFd() >= 0);

  RP_REQUIRE(notifier.notify().ok());

  pollfd pfd{notifier.readFd(), POLLIN, 0};
  int result = poll(&pfd, 1, 100);
  RP_REQUIRE(result > 0);
  RP_REQUIRE((static_cast<unsigned>(pfd.revents) & static_cast<unsigned>(POLLIN)) != 0);

  RP_REQUIRE(notifier.drain().ok());

  result = poll(&pfd, 1, 100);
  RP_REQUIRE(result == 0 ||
             (static_cast<unsigned>(pfd.revents) & static_cast<unsigned>(POLLIN)) == 0);
  return 0;
}
