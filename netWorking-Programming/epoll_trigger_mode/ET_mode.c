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
/*
ET模式：边缘触发模式
1.
当epoll_wait检测到文件描述符上有数据可读时，它会通知应用程序，但不会立即将数据读入缓冲区。
2.应用程序需要在收到通知后，立即读取所有可用的数据，直到缓冲区为空为止，否则可能会错过后续的数据到达。
3.如果应用程序没有及时读取数据，epoll_wait不会再次通知应用程序，
直到有新的数据到达，或者文件描述符上的事件被删除。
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
  if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) < 0) {
    perror("setsockopt error");
    close(listen_fd);
    return -1;
  }
  if (listen(listen_fd, 5) < 0) {
    close(listen_fd);
    perror("listen error");
    return -1;
  }
  int epoll_fd = epoll_create1(0);
  if (epoll_fd < 0) {
    perror("epoll_create1 error");
    close(listen_fd);
    return -1;
  }
  struct epoll_event event;
  event.events = EPOLLIN;
  event.data.fd = listen_fd;
  if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, listen_fd, &event) < 0) {
    perror("epoll_ctl error");
    close(listen_fd);
    close(epoll_fd);
    return -1;
  }
  struct epoll_event events[10];
  while (1) {
    int nfds = epoll_wait(epoll_fd, events, 10, -1);
    for (int i = 0; i < nfds; i++) {
      if (events[i].data.fd == listen_fd) {
        // Handle new connection
        struct sockaddr_in client_addr;
        socklen_t client_addr_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (struct sockaddr *)&client_addr,
                               &client_addr_len);
        if (client_fd < 0) {
          perror("accept error");
          continue;
        }
        event.events = EPOLLIN | EPOLLET; // 设置为边缘触发模式
        event.data.fd = client_fd;
        if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &event) < 0) {
          perror("epoll_ctl error");
          close(client_fd);
          continue;
        }
      } else {
        // Handle data from client
        char buffer[BUFFER_SIZE];
        bzero(buffer, BUFFER_SIZE);
#if 0
        int n = read(events[i].data.fd, buffer, BUFFER_SIZE - 1);
        if (n < 0) {
          perror("read error");
          close(events[i].data.fd);
        } else if (n == 0) {
          // Client closed connection
          close(events[i].data.fd);
        } else {
          // Process received data
          buffer[n] = '\0';
          printf("Received data: %s\n", buffer);
        }
#else
        // 在ET模式下，需要循环读取数据，直到缓冲区为空
        while (1) {
          int n =
              recv(events[i].data.fd, buffer, BUFFER_SIZE - 1, MSG_DONTWAIT);
          if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
              // 没有更多数据可读，退出循环
              break;
            } else {
              perror("recv error");
              close(events[i].data.fd);
              break;
            }
          } else if (n == 0) {
            // Client closed connection
            close(events[i].data.fd);
            break;
          } else {
            // Process received data
            buffer[n] = '\0';
            printf("Received data: %s\n", buffer);
          }
        }
#endif
      }
    }
  }
  close(listen_fd);
  close(epoll_fd);
  return 0;
}