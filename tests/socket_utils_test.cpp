#include "conn_util/socket_utils.h"

#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

#include "test_common.h"

int main() {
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
