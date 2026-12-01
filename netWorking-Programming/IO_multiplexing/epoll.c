#include <arpa/inet.h>
#include <stdio.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#define SERVER_PORT 8080
#define BUFFER_SIZE 1024
/*
epoll的底层原理:
1.epoll 在内核里使用红黑树来跟踪进程所有待检测的文件描述字，把需要监控的 socket
通过 epoll_ctl()
函数加入内核中的红黑树里，红黑树是个高效的数据结构，增删查一般时间复杂度是
O(logn)，通过对这棵黑红树进行操作，这样就不需要像 select/poll
每次操作时都传入整个 socket 集合，只需要传入一个待检测的
socket，减少了内核和用户空间大量的数据拷贝和内存分配。

2. epoll 使用事件驱动的机制，内核里维护了一个链表来记录就绪事件，当某个 socket
有事件发生时，通过回调函数内核会将其加入到这个就绪事件列表中，当用户调用
epoll_wait() 函数时，只会返回有事件发生的文件描述符的个数，不需要像 select/poll
那样轮询扫描整个 socket 集合，大大提高了检测的效率。

3.epoll 的方式即使监听的 Socket
数量越多的时候，效率不会大幅度降低，能够同时监听的 Socket
的数目也非常的多了，上限就为系统定义的进程打开的最大文件描述符个数。因而，epoll
被称为解决 C10K 问题的利器。

4.网上文章不少说，epoll_wait
返回时，对于就绪的事件，epoll使用的是共享内存的方式，即用户态和内核态都指向了就绪链表，所以就避免了内存拷贝消耗。

这是错的！看过 epoll
内核源码的都知道，压根就没有使用共享内存这个玩意。你可以从下面这份代码看到，
epoll_wait 实现的内核代码中调用了 __put_user
函数，这个函数就是将数据从内核拷贝到用户空间。


*/
int main(int argc, char *argv[]) {
  int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd < 0) {
    perror("socket error");
    return -1;
  }
  struct sockaddr_in server_addr;
  bzero(&server_addr, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
  server_addr.sin_port = htons(SERVER_PORT);
  if (bind(listen_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) <
      0) {
    close(listen_fd);
    perror("bind error");
    return -1;
  }
  int opt = 1;
  if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
    close(listen_fd);
    perror("setsockopt error");
    return -1;
  }
  if (listen(listen_fd, 5) < 0) {
    close(listen_fd);
    perror("listen error");
    return -1;
  }
  int epoll_fd = epoll_create1(0);
  if (epoll_fd < 0) {
    close(listen_fd);
    perror("epoll_create1 error");
    return -1;
  }
  struct epoll_event ev, events[1024];
  ev.events = EPOLLIN;
  ev.data.fd = listen_fd;
  if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd,
                &ev) < 0) { // 将监听套接字加入epoll
    close(listen_fd);
    close(epoll_fd);
    perror("epoll_ctl error");
    return -1;
  }
  while (1) {
    int nfds = epoll_wait(epoll_fd, events, 1024, -1);
    if (nfds < 0) {
      perror("epoll_wait error");
      break;
    }
    for (int i = 0; i < nfds; i++) {
      if (events[i].data.fd == listen_fd) {
        struct sockaddr_in client_addr;
        socklen_t client_len = sizeof(client_addr);
        int conn_fd =
            accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
        if (conn_fd < 0) {
          perror("accept error");
          continue;
        }
        printf("New connection from %s:%d\n", inet_ntoa(client_addr.sin_addr),
               ntohs(client_addr.sin_port));
        ev.events = EPOLLIN;
        ev.data.fd = conn_fd;
        if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, conn_fd,
                      &ev) < 0) { // 将新连接加入epoll
          perror("epoll_ctl error");
          close(conn_fd);
        }
        continue;
      }
      if (events[i].events & EPOLLIN) {
        char buffer[BUFFER_SIZE];
        bzero(buffer, BUFFER_SIZE);
        int n = read(events[i].data.fd, buffer, BUFFER_SIZE);
        if (n < 0) {
          perror("read error");
          close(events[i].data.fd);
        } else if (n == 0) {
          printf("Client disconnected\n");
          epoll_ctl(epoll_fd, EPOLL_CTL_DEL, events[i].data.fd, NULL);
          close(events[i].data.fd);
        } else {
          printf("Received data: %s\n", buffer);
          write(events[i].data.fd, buffer, n); // 回显数据
        }
      }
    }
  }
  close(listen_fd);
  close(epoll_fd);
  return 0;
}