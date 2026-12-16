#include <arpa/inet.h>
#include <stdio.h>
#include <string.h>
#include <sys/select.h>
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
  memset(&server_addr, 0, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(SERVER_PORT);
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY);

  // 端口复用：避免服务器重启时 TIME_WAIT 状态的端口导致 bind 失败
  int opt = 1;
  setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  // 注意顺序：必须先 bind 再 listen，反过来 listen 会失败
  if (bind(listen_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) <
      0) {
    perror("bind error");
    return -1;
  }
  if (listen(listen_fd, 5) < 0) {
    perror("listen error");
    return -1;
  }

  // read_fds 是"我长期关心的集合"，必须一直保留；
  // 而 select 会就地修改传入的集合，所以每轮都要拿它的副本去调用。
  fd_set read_fds;
  FD_ZERO(&read_fds); // 必须清零：fd_set 是栈上的未初始化内存
  FD_SET(listen_fd, &read_fds); // 把监听 fd 对应的位置 1
  int max_fd = listen_fd;

  while (1) {
    fd_set temp_fds = read_fds;

    // 第一个参数是"最大 fd + 1"：内核只扫描 [0, nfds) 这一段
    int ret = select(max_fd + 1, &temp_fds, NULL, NULL, NULL);
    if (ret < 0) {
      perror("select error");
      return -1;
    } else if (ret == 0) {
      continue; // 超时（这里是永久阻塞，实际走不到）
    }

    // 1) 监听套接字就绪 —— 有新连接进来
    if (FD_ISSET(listen_fd, &temp_fds)) {
      struct sockaddr_in client_addr;
      socklen_t client_len = sizeof(client_addr);
      int client_fd =
          accept(listen_fd, (struct sockaddr *)&client_addr, &client_len);
      if (client_fd < 0) {
        perror("accept error");
      } else {
        printf("client connected: %s:%d\n", inet_ntoa(client_addr.sin_addr),
               ntohs(client_addr.sin_port));
        FD_SET(client_fd, &read_fds); // 新连接加入关心集合
        if (client_fd > max_fd)
          max_fd = client_fd;
      }
    }

    // 2) 其余 fd 就绪 —— 有数据可读，或对端已关闭
    for (int i = listen_fd + 1; i <= max_fd; i++) {
      if (!FD_ISSET(i, &temp_fds))
        continue;

      char buffer[BUFFER_SIZE];
      memset(buffer, 0, sizeof(buffer));
      int n = read(i, buffer, sizeof(buffer) - 1); // 留 1 字节给 '\0'
      if (n < 0) {
        perror("read error");
        close(i);
        FD_CLR(i, &read_fds);
      } else if (n == 0) {
        printf("client disconnected\n");
        close(i);
        FD_CLR(i, &read_fds);
      } else {
        printf("received data: %s\n", buffer);
      }
    }
  }

  close(listen_fd);
  return 0;
}