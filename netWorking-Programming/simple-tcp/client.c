#include <arpa/inet.h>
#include <stdio.h>
#include <strings.h>
#include <sys/socket.h>
#include <unistd.h>
#define BUFFER_SIZE 1024
#define SERVER_PORT 8080
#define SERVER_IP "127.0.0.1"
int main(int argc, char *argv[]) {
  int conn_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (conn_fd < 0) {
    perror("socket error");
    return -1;
  }
  struct sockaddr_in server_addr;
  bzero(&server_addr, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_port = htons(SERVER_PORT);
  inet_pton(AF_INET, SERVER_IP, &server_addr.sin_addr);
  if (connect(conn_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) <
      0) {
    perror("connect error");
    close(conn_fd);
    return -1;
  }
  // TODO: add your code here
  send(conn_fd, "Hello, server!\n", 15, 0);
  char buffer[BUFFER_SIZE];
  bzero(buffer, BUFFER_SIZE);
  int n = read(conn_fd, buffer, BUFFER_SIZE);
  if (n < 0) {
    perror("read error");
    close(conn_fd);
    return -1;
  } else if (n == 0) {
    printf("server closed connection\n");
  } else {
    printf("received: %s", buffer);
  }
  close(conn_fd);
  return 0;
}