#include <arpa/inet.h>
#include <cstring>
#include <iostream>
#include <string>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
const uint16_t ServerPort = 8080;
const uint16_t MaxEventNum = 1024;
const uint32_t MaxBufferSize = 1024;
void LTFunc() {
  // LT模式
  int listenfd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in server_addr;
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(ServerPort);
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
  if (bind(listenfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) ==
      -1) {
    close(listenfd);
    throw std::runtime_error("bind error" + std::string(strerror(errno)));
  }
  listen(listenfd, 10);
  int epollfd = epoll_create1(0);
  struct epoll_event ev, events[MaxEventNum];
  ev.events = EPOLLIN;
  ev.data.fd = listenfd;
  if (epoll_ctl(epollfd, EPOLL_CTL_ADD, listenfd, &ev) == -1) {
    close(listenfd);
    close(epollfd);
    throw std::runtime_error("epoll_ctl error" + std::string(strerror(errno)));
    throw std::runtime_error("epoll_ctl error" + std::string(strerror(errno)));
  }
  while (true) {
    int nready = epoll_wait(epollfd, events, MaxEventNum, -1);
    if (nready == -1) {
      close(listenfd);
      close(epollfd);
      throw std::runtime_error("epoll_wait error" +
                               std::string(strerror(errno)));
    }
    for (int i = 0; i < nready; ++i) {
      if (events[i].data.fd == listenfd) {
        int connfd = accept(listenfd, nullptr, nullptr);
        ev.events = EPOLLIN;
        ev.data.fd = connfd;
        if (epoll_ctl(epollfd, EPOLL_CTL_ADD, connfd, &ev) == -1) {
          close(listenfd);
          close(epollfd);
          throw std::runtime_error("epoll_ctl error" +
                                   std::string(strerror(errno)));
        }
      } else {
        char buffer[MaxBufferSize];
        int n = read(events[i].data.fd, buffer, MaxBufferSize);
        if (n == -1) {
          close(events[i].data.fd);
          epoll_ctl(epollfd, EPOLL_CTL_DEL, events[i].data.fd, &ev);
        } else if (n == 0) {
          close(events[i].data.fd);
          epoll_ctl(epollfd, EPOLL_CTL_DEL, events[i].data.fd, &ev);
        } else {
          write(events[i].data.fd, buffer, n);
        }
      }
    }
  }
}
void ETFunc() {
  // ET模式
  int listenfd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in server_addr;
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(ServerPort);
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
  if (bind(listenfd, (struct sockaddr *)&server_addr, sizeof(server_addr)) ==
      -1) {
    close(listenfd);
    throw std::runtime_error("bind error" + std::string(strerror(errno)));
  }
  listen(listenfd, 10);
  int epollfd = epoll_create1(0);
  struct epoll_event ev, events[MaxEventNum];
  ev.events = EPOLLIN | EPOLLET;
  ev.data.fd = listenfd;
  if (epoll_ctl(epollfd, EPOLL_CTL_ADD, listenfd, &ev) == -1) {
    close(listenfd);
    close(epollfd);
    throw std::runtime_error("epoll_ctl error" + std::string(strerror(errno)));
  }
  while (true) {
    int nready = epoll_wait(epollfd, events, MaxEventNum, -1);
    if (nready == -1) {
      close(listenfd);
      close(epollfd);
      throw std::runtime_error("epoll_wait error" +
                               std::string(strerror(errno)));
    }
    for (int i = 0; i < nready; ++i) {
      if (events[i].data.fd == listenfd) {
        int connfd = accept(listenfd, nullptr, nullptr);
        ev.events = EPOLLIN | EPOLLET;
        ev.data.fd = connfd;
        if (epoll_ctl(epollfd, EPOLL_CTL_ADD, connfd, &ev) == -1) {
          close(listenfd);
          close(epollfd);
        }
      } else {
        char buffer[5];
        while (true) {
          int n = read(events[i].data.fd, buffer, 5);
          if (n == -1) {
            close(events[i].data.fd);
            epoll_ctl(epollfd, EPOLL_CTL_DEL, events[i].data.fd, &ev);
            break;
          } else if (n == 0) {
            close(events[i].data.fd);
            epoll_ctl(epollfd, EPOLL_CTL_DEL, events[i].data.fd, &ev);
            break;
          } else {
            write(events[i].data.fd, buffer, n);
          }
        }
      }
    }
  }
}
int main() {
  try {
    //LTFunc();
     ETFunc();
  } catch (const std::exception &e) {
    std::cerr << e.what() << '\n';
  }
}