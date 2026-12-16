#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#define SERVER_PORT 8080
#define BUFFER_SIZE 5
#define MAX_EVENTS 10

// 把 fd 设为非阻塞：ET 模式下这是硬性前提
static void set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0)
    return;
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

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
  event.events = EPOLLIN; // 监听 fd 保持 LT：accept 一次就够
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
        continue;
      perror("epoll_wait error");
      break;
    }

    for (int i = 0; i < nfds; i++) {
      if (events[i].data.fd == listen_fd) {
        struct sockaddr_in client_addr;
        socklen_t client_addr_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr,
                               &client_addr_len);
        if (client_fd < 0) {
          perror("accept error");
          continue;
        }
        set_nonblocking(client_fd);       // 硬性前提：非阻塞
        event.events = EPOLLIN | EPOLLET; // 边缘触发
        event.data.fd = client_fd;
        if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &event) < 0) {
          perror("epoll_ctl error");
          close(client_fd);
        }
        continue;
      }

      // ET 的正确读法：一次通知，循环读到 EAGAIN 为止
      int fd = events[i].data.fd;
      while (1) {
        char buffer[BUFFER_SIZE];
        bzero(buffer, BUFFER_SIZE);
        int n = read(fd, buffer, BUFFER_SIZE - 1);
        if (n > 0) {
          buffer[n] = '\0';
          printf("Received data: %s\n", buffer);
          continue; // 还有可能没读完，继续读
        }
        if (n == 0) {
          // 对端关闭
          close(fd);
          break;
        }
        // n < 0：看 errno 决定下一步
        if (errno == EINTR)
          continue; // 被信号打断，重试
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
          break; // 缓冲区读干净了，退出循环，回去等下一次通知
        }
        perror("read error");
        close(fd);
        break;
      }
    }
  }

  close(listen_fd);
  close(epoll_fd);
  return 0;
}