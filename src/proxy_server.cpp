#include "redis_proxy/proxy_server.h"

#include <poll.h>
#include <unistd.h>

#include <cerrno>
#include <csignal>
#include <iostream>
#include <utility>

#include "conn_util/socket_utils.h"

namespace redis_proxy {

ProxyServer::ProxyServer(Config config)
    : config_(std::move(config)), rules_(CommandRules::Default()) {}

int ProxyServer::run() {
  std::signal(SIGPIPE, SIG_IGN);
  listen_fd_ = conn_util::CreateTcpListenSocket(config_.listen, 1024);
  if (listen_fd_ < 0) {
    std::cerr << "failed to listen on " << config_.listen.toString() << "\n";
    return 1;
  }
  for (int i = 0; i < config_.workers; ++i) {
    auto worker = std::make_unique<Worker>(config_, &rules_);
    if (!worker->valid()) {
      std::cerr << "failed to initialize worker notifier\n";
      ::close(listen_fd_);
      listen_fd_ = -1;
      return 1;
    }
    workers_.push_back(std::move(worker));
  }
  for (auto& worker : workers_) {
    worker->start();
  }
  acceptLoop();
  return 0;
}

void ProxyServer::acceptLoop() {
  std::size_t next_worker = 0;
  while (true) {
    sockaddr_in addr;
    socklen_t len = sizeof(addr);
    int fd = ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
    if (fd < 0) {
      if (errno == EMFILE || errno == ENFILE) {
        ::poll(nullptr, 0, 50);
      } else if (errno != EINTR) {
        pollfd pfd{listen_fd_, POLLIN | POLLERR | POLLHUP, 0};
        ::poll(&pfd, 1, 1000);
      }
      continue;
    }
    if (conn_util::SetNonBlocking(fd) != 0) {
      ::close(fd);
      continue;
    }
    conn_util::SetTcpNoDelay(fd);
    workers_[next_worker]->dispatchFd(fd);
    next_worker = (next_worker + 1) % workers_.size();
  }
}

}  // namespace redis_proxy
