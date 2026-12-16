#include <arpa/inet.h>
#include <stdio.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>

#define BUFFER_SIZE 1024
#define SERVER_PORT 8080

int main(int argc, char *argv[]) {
  // 1. socket：创建监听套接字（相当于买了一部电话）
  int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (listen_fd < 0) {
    perror("socket error");
    return -1;
  }

  // 2. 填充地址结构体（相当于决定装哪个号码）
  struct sockaddr_in server_addr;
  bzero(&server_addr, sizeof(server_addr));        // 顺带清掉 sin_zero
  server_addr.sin_family = AF_INET;                // 地址族：IPv4
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY); // 监听本机所有网卡
  server_addr.sin_port = htons(SERVER_PORT); // 端口：主机序 → 网络序

  // 端口复用：服务器重启时旧连接可能还在 TIME_WAIT 占着端口，
  // 不设置这个选项，bind 会直接失败（Address already in use）
  int opt = 1;
  if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
    perror("setsockopt error");
    close(listen_fd);
    return -1;
  }

  // 3. bind：把地址绑定到套接字（把号码装到电话上）
  if (bind(listen_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) <
      0) {
    perror("bind error");
    close(listen_fd);
    return -1;
  }

  // 4. listen：主动套接字 → 被动套接字，开始排队等连接
  if (listen(listen_fd, 5) < 0) {
    perror("listen error");
    close(listen_fd);
    return -1;
  }

  // 5. accept：阻塞在这里，直到有客户端连上来
  struct sockaddr_in client_addr;
  socklen_t client_len = sizeof(client_addr);
  int conn_fd = accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
  if (conn_fd < 0) {
    perror("accept error");
    close(listen_fd);
    return -1;
  }
  printf("client connected: %s:%d\n", inet_ntoa(client_addr.sin_addr),
         ntohs(client_addr.sin_port));

  // 6. 收发数据：read 返回 0 表示对端已关闭
  while (1) {
    char buffer[BUFFER_SIZE];
    bzero(buffer, sizeof(buffer));
    int n = read(conn_fd, buffer, sizeof(buffer) - 1); // 留 1 字节给 '\0'
    if (n < 0) {
      perror("read error");
      break;
    } else if (n == 0) {
      printf("client closed\n");
      break;
    } else {
      printf("received: %s", buffer);
      write(conn_fd, buffer, n); // 回显：用 n，不能用 strlen
    }
  }

  close(conn_fd);
  close(listen_fd);
  return 0;
}