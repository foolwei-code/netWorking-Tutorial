#include <arpa/inet.h>
#include <stdio.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#define SERVER_PORT 8080
#define BUFFER_SIZE 5
/*
LT模式（Level
Triggered）是epoll的默认工作模式，它的特点是只要文件描述符上有数据可读，epoll_wait就会一直返回该文件描述符，直到数据被读取完毕为止。也就是说，如果一个文件描述符上有数据可读，而应用程序没有及时读取，那么epoll_wait会一直返回该文件描述符，导致应用程序可能会陷入忙等待的状态。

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
   int opt = 1;
  if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt)) < 0) {
    perror("setsockopt error");
    close(listen_fd);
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
        event.events = EPOLLIN;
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
      }
    }
  }
  close(listen_fd);
  close(epoll_fd);
  return 0;
}