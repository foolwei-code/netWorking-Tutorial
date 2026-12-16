#include <arpa/inet.h>
#include <stdio.h>
#include <string.h>
#include <strings.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <unistd.h>

#define SERVER_PORT 8080
#define BUFFER_SIZE 1024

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

  // fds[0] 固定放监听 fd，后面依次追加客户端连接
  struct pollfd fds[1024];
  fds[0].fd = listen_fd;
  fds[0].events = POLLIN;
  int count = 1; // 当前数组里有效元素的个数

  while (1) {
    int ret = poll(fds, count, -1); // -1 表示永久阻塞，直到有事件
    if (ret < 0) {
      perror("poll error");
      return -1;
    } else if (ret == 0) {
      continue;
    }

    for (int i = 0; i < count; i++) {
      if (!(fds[i].revents & POLLIN))
        continue; // revents 由内核每轮重填

      if (i == 0) {
        // 监听 fd 就绪：接受新连接
        struct sockaddr_in client_addr;
        socklen_t client_addr_len = sizeof(client_addr);
        int conn_fd = accept(listen_fd, (struct sockaddr *)&client_addr,
                             &client_addr_len);
        if (conn_fd < 0) {
          perror("accept error");
          continue; // 单个 accept 失败不该让整个服务器退出
        }
        printf("new client connected: %s:%d\n", inet_ntoa(client_addr.sin_addr),
               ntohs(client_addr.sin_port));
        fds[count].fd = conn_fd;
        fds[count].events = POLLIN;
        count++;
      } else {
        char buffer[BUFFER_SIZE];
        memset(buffer, 0, sizeof(buffer));
        int len = read(fds[i].fd, buffer, sizeof(buffer) - 1);
        if (len < 0) {
          perror("read error");
          close(fds[i].fd);
          fds[i].fd = -1; // 置 -1：内核会忽略这一项，数组不用搬移
        } else if (len == 0) {
          close(fds[i].fd);
          fds[i].fd = -1;
        } else {
          printf("received data: %s\n", buffer);
          write(fds[i].fd, buffer, len); // 回显
        }
      }
    }
  }

  close(listen_fd);
  return 0;
}