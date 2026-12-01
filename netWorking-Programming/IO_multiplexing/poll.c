#include <arpa/inet.h>
#include <stdio.h>
#include <strings.h>
#include <sys/poll.h>
#include <sys/socket.h>
#include <unistd.h>
#define SERVER_PORT 8080
#define BUFFER_SIZE 1024
/*
poll的底层原理:
poll突破了文件描述符的限制, 可以同时监听任意数量的文件描述符,
通过传入一个pollfd结构体数组来实现. pollfd结构体包含了文件描述符和事件类型,
当有事件发生时, poll会返回并设置revents字段
因为其底层是以链表的显示方式来存储文件描述符, 所以在监听大量文件描述符时,
poll的性能会比select更好

poll的缺点:
1.与select一样, poll也需要遍历整个pollfd数组来查找就绪的文件描述符,
2.它同样涉及到用户态->内核态与内核态->用户态的拷贝, 这会带来一定的性能开销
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
  // 设置端口复用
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
  struct pollfd fds[1024];
  fds[0].fd = listen_fd;
  fds[0].events = POLLIN;
  int count = 1;
  while (1) {
    int ret = poll(fds, count, -1);
    if (ret < 0) {
      perror("poll error");
      return -1;
    } else if (ret == 0) {
      continue;
    } else {
      for (int i = 0; i < count; i++) {
        if (fds[i].revents & POLLIN) {
          if (i == 0) {
            struct sockaddr_in client_addr;
            socklen_t client_addr_len = sizeof(client_addr);
            int conn_fd = accept(listen_fd, (struct sockaddr *)&client_addr,
                                 &client_addr_len);
            if (conn_fd < 0) {
              perror("accept error");
              close(listen_fd);
              return -1;
            }
            printf("new client connected: %s:%d\n",
                   inet_ntoa(client_addr.sin_addr),
                   ntohs(client_addr.sin_port));
            fds[count].fd = conn_fd;
            fds[count].events = POLLIN;
            count++;
          } else {
            char buffer[BUFFER_SIZE];
            int len = read(fds[i].fd, buffer, BUFFER_SIZE);
            if (len < 0) {
              perror("read error");
              close(fds[i].fd);
              fds[i].fd = -1;
            } else if (len == 0) {
              close(fds[i].fd);
              fds[i].fd = -1;
            } else {
              printf("received data: %s\n", buffer);
              write(fds[i].fd, buffer, len);
            }
          }
        }
      }
    }
  }
  close(listen_fd);
  return 0;
}