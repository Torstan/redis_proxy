#include "conn_util/endpoint.h"

#include "test_common.h"

int main() {
  conn_util::Endpoint ep;
  RP_REQUIRE(conn_util::Endpoint::parse("127.0.0.1:6379", &ep));
  RequireEqual(ep.host(), "127.0.0.1");
  RP_REQUIRE(ep.port() == 6379);

  RP_REQUIRE(!conn_util::Endpoint::parse("invalid", &ep));
  RP_REQUIRE(!conn_util::Endpoint::parse(":6379", &ep));
  RP_REQUIRE(!conn_util::Endpoint::parse("host:", &ep));

  conn_util::Endpoint constructed("192.168.1.1", 8080);
  RequireEqual(constructed.toString(), "192.168.1.1:8080");
  return 0;
}
