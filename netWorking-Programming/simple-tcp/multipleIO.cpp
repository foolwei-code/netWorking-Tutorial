#include <arpa/inet.h>
#include <iostream>
#include <string>
#include <sys/epoll.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>
const uint16_t ServerPort = 8080;
const uint32_t BufferSize = 1024;
void f1() {
  int listenFd = socket(AF_INET, SOCK_STREAM, 0);
  if (listenFd < 0) {
    throw std::string("socket error");
  }
  sockaddr_in serverAddr{};
  serverAddr.sin_family = AF_INET;
  serverAddr.sin_port = htons(8080);
  serverAddr.sin_addr.s_addr = htonl(INADDR_ANY);
  if (bind(listenFd, (sockaddr *)&serverAddr, sizeof(serverAddr)) < 0) {
    close(listenFd);
    throw std::string("bind error");
  }
  if (listen(listenFd, 10) < 0) {
    close(listenFd);
    throw std::string("listen error");
  }
  fd_set readfds{};
  FD_ZERO(&readfds);
  FD_SET(listenFd, &readfds);
  int maxfd = listenFd;
  while (true) {
    fd_set tmpfds = readfds;
    int ret = select(maxfd + 1, &tmpfds, nullptr, nullptr, nullptr);
    if (ret < 0) {
      close(listenFd);
      throw std::string("select error");
    }
    for (int i = listenFd; i <= maxfd; ++i) {
      if (FD_ISSET(i, &tmpfds)) {
        if (i == listenFd) {
          // new connection
          sockaddr_in clientAddr{};
          socklen_t clientAddrLen = sizeof(clientAddr);
          int clientFd =
              accept(listenFd, (sockaddr *)&clientAddr, &clientAddrLen);
          if (clientFd < 0) {
            close(listenFd);
            throw std::string("accept error");
          }
          FD_SET(clientFd, &readfds);
          if (clientFd > maxfd) {
            maxfd = clientFd;
          }
        } else {
          // read data
          char buffer[BufferSize];
          ssize_t n = read(i, buffer, BufferSize);
          if (n < 0) {
            close(i);
            FD_CLR(i, &readfds);
            throw std::string("read error");
          } else if (n == 0) {
            // close connection
            close(i);
            FD_CLR(i, &readfds);
          } else {
            // write data
            write(i, buffer, n);
          }
        }
      }
    }
  }
  close(listenFd);
}

void f2() {
  int listenFd = socket(AF_INET, SOCK_STREAM, 0);
  if (listenFd < 0) {
    throw std::string("socket error");
  }
  sockaddr_in serverAddr{};
  serverAddr.sin_family = AF_INET;
  serverAddr.sin_port = htons(8080);
  serverAddr.sin_addr.s_addr = htonl(INADDR_ANY);
  if (bind(listenFd, (sockaddr *)&serverAddr, sizeof(serverAddr)) < 0) {
    close(listenFd);
    throw std::string("bind error");
  }
  if (listen(listenFd, 10) < 0) {
    close(listenFd);
    throw std::string("listen error");
  }
  int epollFd = epoll_create1(0);
  if (epollFd < 0) {
    close(listenFd);
    throw std::string("epoll_create1 error");
  }
  epoll_event event{};
  event.events = EPOLLIN;
  event.data.fd = listenFd;
  if (epoll_ctl(epollFd, EPOLL_CTL_ADD, listenFd, &event) < 0) {
    close(listenFd);
    close(epollFd);
    throw std::string("epoll_ctl error");
  }
  epoll_event events[10]{};
  while (true) {
    int nready = epoll_wait(epollFd, events, 10, -1);
    if (nready < 0) {
      close(listenFd);
      close(epollFd);
      throw std::string("epoll_wait error");
    } else {
      for (int i = 0; i < nready; ++i) {
        if (events[i].data.fd == listenFd) {
          // new connection
          sockaddr_in clientAddr{};
          socklen_t clientAddrLen = sizeof(clientAddr);
          int clientFd =
              accept(listenFd, (sockaddr *)&clientAddr, &clientAddrLen);
          if (clientFd < 0) {
            close(listenFd);
            close(epollFd);
            throw std::string("accept error");
          }
          event.events = EPOLLIN;
          event.data.fd = clientFd;
          if (epoll_ctl(epollFd, EPOLL_CTL_ADD, clientFd, &event) < 0) {
            close(listenFd);
            close(epollFd);
            throw std::string("epoll_ctl error");
          }
        } else {
          // read data
          char buffer[BufferSize];
          ssize_t n = read(events[i].data.fd, buffer, BufferSize);
          if (n < 0) {
            close(events[i].data.fd);
            throw std::string("read error");
          } else if (n == 0) {
            // close connection
            close(events[i].data.fd);
          } else {
            // write data
            write(events[i].data.fd, buffer, n);
          }
        }
      }
    }
  }
}
int main() {
  try {
    // f1();
    f2();
  } catch (const std::string &e) {
    std::cerr << e << std::endl;
  }
}