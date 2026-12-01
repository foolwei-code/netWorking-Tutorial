#include <arpa/inet.h>
#include <stdio.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>
#define BUFFER_SIZE 1024
#define PORT 8080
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
  server_addr.sin_port = htons(PORT);
   // 设置端口复用
  int opt = 1;
  setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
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
   struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);
    int conn_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
    if (conn_fd < 0) {
      perror("accept error");
        return -1;
    }
    while (1) {
      char buffer[BUFFER_SIZE];
      bzero(buffer, BUFFER_SIZE);
      int n = read(conn_fd, buffer, BUFFER_SIZE);
      if (n < 0) {
        perror("read error");
        close(conn_fd);
        close(listen_fd);
        return -1;
      } else if (n == 0) {
        printf("client close\n");
        break;
      } else {
        printf("received: %s", buffer);
        write(conn_fd, buffer, n);
      }
    }
    close(conn_fd);
    close(listen_fd);
    return 0;
}