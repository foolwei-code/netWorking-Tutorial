#include <arpa/inet.h>
#include <stdio.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>
#define SERVER_PORT 8080
#define BUFFER_SIZE 1024
/*
select 的底层原理
select 的集合本质就是一个long
类型的数组，数组的每一位对应一个文件描述符，数组的每一位的值为 1
表示该文件描述符被设置了，为 0 表示没有设置。
select 的集合大小是固定的，为 1024，所以 select 的最大文件描述符数量也是 1024。
本质就是位图的思想

当select进行监听的时候，会将用户态的位图拷贝到内核态，然后内核态进行监听，当有事件发生的时候，内核态会将位图拷贝回用户态，然后用户态进行遍历，找到发生事件的文件描述符，然后进行相应的操作。
select的优点:
1.简单易用
2.可以跨平台使用
select的缺点:
1.文件描述符数量有限制，最大为1024
2.每次调用select都需要将用户态的位图拷贝到内核态，然后内核态进行监听，当有事件发生的时候，内核态会将位
图拷贝回用户态，然后用户态进行遍历，找到发生事件的文件描述符，然后进行相应的操作。这个过程比较耗时。
*/
int main(int argc, char *argv[]) {
  int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd < 0) {
    perror("socket error");
    return -1;
  }
  struct sockaddr_in server_addr;
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(SERVER_PORT);
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
  if (bind(listen_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) <
      0) {
    perror("bind error");
    return -1;
  }
  // 设置端口复用
  int opt = 1;
  setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
  if (listen(listen_fd, 5) < 0) {
    perror("listen error");
    return -1;
  }
  fd_set read_fds;
  FD_SET(listen_fd, &read_fds);
  int max_fd = listen_fd;
  while (1) {
    fd_set temp_fds = read_fds;
    int ret = select(max_fd + 1, &temp_fds, NULL, NULL, NULL);
    if (ret < 0) {
      perror("select error");
      return -1;
    } else if (ret == 0)
      continue;
    if (FD_ISSET(listen_fd, &temp_fds)) {
      struct sockaddr_in client_addr;
      socklen_t client_len = sizeof(client_addr);
      int client_fd =
          accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
      printf("client connected: %s:%d\n", inet_ntoa(client_addr.sin_addr),
             ntohs(client_addr.sin_port));
      if (client_fd < 0) {
        perror("accept error");
        continue;
      }
      FD_SET(client_fd, &read_fds);
      if (client_fd > max_fd)
        max_fd = client_fd;
    } else {
      for (int i = listen_fd + 1; i <= max_fd; i++) {
        if (FD_ISSET(i, &temp_fds)) {
          char buffer[BUFFER_SIZE];
          int ret = read(i, buffer, sizeof(buffer));
          if (ret < 0) {
            perror("read error");
            close(i);
            FD_CLR(i, &read_fds);
          } else if (ret == 0) {
            printf("client disconnected\n");
            close(i);
            FD_CLR(i, &read_fds);
          } else {
            printf("received data: %s\n", buffer);
          }
        }
      }
    }
  }
  close(listen_fd);
  return 0;
}