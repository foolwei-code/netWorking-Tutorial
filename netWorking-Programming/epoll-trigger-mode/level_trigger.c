#include <arpa/inet.h>
#include <errno.h>
#include <stdio.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#define SERVER_PORT 8080
#define BUFFER_SIZE 5
#define MAX_EVENTS 10

int main(void) {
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

  // 端口复用：只解决 TIME_WAIT 期间重启 bind 失败的问题，
  // 不会让两个进程同时监听 8080
  int opt = 1;
  if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
    perror("setsockopt error");
    close(listen_fd);
    return -1;
  }
  if (bind(listen_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) <
      0) {
    perror("bind error");
    close(listen_fd);
    return -1;
  }
  if (listen(listen_fd, 5) < 0) {
    perror("listen error");
    close(listen_fd);
    return -1;
  }

  int epoll_fd = epoll_create1(0);
  if (epoll_fd < 0) {
    perror("epoll_create1 error");
    close(listen_fd);
    return -1;
  }

  struct epoll_event event;
  event.events = EPOLLIN; // 不设 EPOLLET，就是水平触发（LT）
  event.data.fd = listen_fd;
  if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &event) < 0) {
    perror("epoll_ctl error");
    close(listen_fd);
    close(epoll_fd);
    return -1;
  }

  struct epoll_event events[MAX_EVENTS];
  while (1) {
    int nfds = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);
    if (nfds < 0) {
      if (errno == EINTR)
        continue; // 被信号打断，重来
      perror("epoll_wait error");
      break;
    }

    for (int i = 0; i < nfds; i++) {
      if (events[i].data.fd == listen_fd) {
        // 监听 fd 就绪：接受新连接
        struct sockaddr_in client_addr;
        socklen_t client_addr_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr,
                               &client_addr_len);
        if (client_fd < 0) {
          perror("accept error");
          continue;
        }
        event.events = EPOLLIN; // 客户端连接同样用 LT
        event.data.fd = client_fd;
        if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &event) < 0) {
          perror("epoll_ctl error");
          close(client_fd);
        }
        continue;
      }

      // 普通连接：每次通知只读一次，读多少算多少
      char buffer[BUFFER_SIZE];
      bzero(buffer, BUFFER_SIZE);
      int n = read(events[i].data.fd, buffer, BUFFER_SIZE - 1);
      if (n < 0) {
        if (errno == EINTR)
          continue;
        perror("read error");
        close(events[i].data.fd); // close 会自动把 fd 从 epoll 里摘掉
      } else if (n == 0) {
        // 对端关闭
        close(events[i].data.fd);
      } else {
        buffer[n] = '\0';
        printf("Received data: %s\n", buffer);
      }
    }
  }

  close(listen_fd);
  close(epoll_fd);
  return 0;
}