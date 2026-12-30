#include <fcntl.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include "conn_util/endpoint.h"
#include "conn_util/fd_notifier.h"
#include "conn_util/socket_utils.h"
#include "conn_util/status.h"
#include "test_common.h"

int main() {
  // Endpoint parsing and formatting
  {
    conn_util::Endpoint ep;
    RP_REQUIRE(conn_util::Endpoint::parse("127.0.0.1:6379", &ep));
    RequireEqual(ep.host(), "127.0.0.1");
    RP_REQUIRE(ep.port() == 6379);

    RP_REQUIRE(!conn_util::Endpoint::parse("invalid", &ep));
    RP_REQUIRE(!conn_util::Endpoint::parse(":6379", &ep));
    RP_REQUIRE(!conn_util::Endpoint::parse("host:", &ep));

    conn_util::Endpoint constructed("192.168.1.1", 8080);
    RequireEqual(constructed.toString(), "192.168.1.1:8080");
  }

  // FdNotifier wake and drain
  {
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
  }

  // Socket options
  {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    RP_REQUIRE(fd >= 0);
    RP_REQUIRE(conn_util::SetNonBlocking(fd) == 0);
    int flags = fcntl(fd, F_GETFL, 0);
    close(fd);
    RP_REQUIRE((static_cast<unsigned>(flags) & static_cast<unsigned>(O_NONBLOCK)) != 0);
  }
  {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    RP_REQUIRE(fd >= 0);
    int result = conn_util::SetTcpNoDelay(fd);
    close(fd);
    RP_REQUIRE(result == 0);
  }
  return 0;
}
