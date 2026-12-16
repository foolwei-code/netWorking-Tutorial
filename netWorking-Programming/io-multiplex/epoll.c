#include <arpa/inet.h>
#include <stdio.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#define SERVER_PORT 8080
#define BUFFER_SIZE 1024
#define MAX_EVENTS 1024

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

  int opt = 1;
  if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
    close(listen_fd);
    perror("setsockopt error");
    return -1;
  }
  if (bind(listen_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) <
      0) {
    close(listen_fd);
    perror("bind error");
    return -1;
  }
  if (listen(listen_fd, 5) < 0) {
    close(listen_fd);
    perror("listen error");
    return -1;
  }

  // 1. 创建 epoll 实例（内核里那棵红黑树的句柄）
  int epoll_fd = epoll_create1(0);
  if (epoll_fd < 0) {
    close(listen_fd);
    perror("epoll_create1 error");
    return -1;
  }

  // 2. 把监听 fd 挂到红黑树上
  struct epoll_event ev, events[MAX_EVENTS];
  ev.events = EPOLLIN;
  ev.data.fd = listen_fd;
  if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &ev) < 0) {
    close(listen_fd);
    close(epoll_fd);
    perror("epoll_ctl error");
    return -1;
  }

  while (1) {
    // 3. 只等就绪的：nfds 就是本次就绪的事件个数，不用扫全量
    int nfds = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);
    if (nfds < 0) {
      perror("epoll_wait error");
      break;
    }

    for (int i = 0; i < nfds; i++) {
      // 监听 fd 就绪：有新连接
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

        ev.events = EPOLLIN; // 新连接默认用水平触发
        ev.data.fd = conn_fd;
        if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, conn_fd, &ev) < 0) {
          perror("epoll_ctl error");
          close(conn_fd);
        }
        continue;
      }

      // 普通连接就绪：读数据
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
          write(events[i].data.fd, buffer, n); // 回显
        }
      }
    }
  }

  close(listen_fd);
  close(epoll_fd);
  return 0;
}