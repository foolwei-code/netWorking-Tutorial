/*
实现单线程单Reactor模型
*/
#include <arpa/inet.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#define SERVER_PORT 8080
#define BUFFER_SIZE 1024
typedef struct connection connection_t;
typedef void (*handler_t)(int, connection_t *);
typedef struct connection {
  int fd;
  int is_listening; // 是否是监听套接字
  char write_buffer[BUFFER_SIZE];
  char read_buffer[BUFFER_SIZE];
  int read_buffer_len;
  int write_buffer_len;
  handler_t read_cb;
  handler_t write_cb;
  handler_t accept_cb;
} connection_t;
static void read_callback(int fd, connection_t *conn);
static void write_callback(int fd, connection_t *conn);
static void accept_callback(int fd, connection_t *conn);
static int g_epoll_fd = -1;
static int epoll_add(int fd, uint32_t events, void *ptr) {
  struct epoll_event ev;
  bzero(&ev, sizeof(ev));
  ev.events = events;
  ev.data.ptr = ptr;
  return epoll_ctl(g_epoll_fd, EPOLL_CTL_ADD, fd, &ev);
}

static int epoll_mod(int fd, uint32_t events, void *ptr) {
  struct epoll_event ev;
  bzero(&ev, sizeof(ev));
  ev.events = events;
  ev.data.ptr = ptr;
  return epoll_ctl(g_epoll_fd, EPOLL_CTL_MOD, fd, &ev);
}

static connection_t *connection_new(int fd) {
  connection_t *conn = (connection_t *)malloc(sizeof(connection_t));
  if (!conn)
    return NULL;
  conn->fd = fd;
  conn->read_buffer_len = 0;
  conn->write_buffer_len = 0;
  conn->is_listening = 0;
  conn->read_cb = read_callback;
  conn->write_cb = write_callback;
  conn->accept_cb = accept_callback;
  return conn;
}
static void connector_free(connection_t *conn) {
  if (!conn)
    return;
  if (conn->fd >= 0) {
    epoll_ctl(g_epoll_fd, EPOLL_CTL_DEL, conn->fd, NULL);
    close(conn->fd);
    conn->fd = -1;
  }
  free(conn);
}
static void read_callback(int fd, connection_t *conn) {
  if (conn->is_listening) {
    conn->accept_cb(fd, conn);
    return;
  }
  int n = read(fd, conn->read_buffer, BUFFER_SIZE);
  if (n < 0) {
    perror("read");
    connector_free(conn);
    return;
  }
  if (n == 0) {
    printf("Client closed connection\n");
    connector_free(conn);
    return;
  }
  conn->read_buffer_len = n;
  printf("Received: %.*s\n", n, conn->read_buffer);
  // Echo back the data
  memcpy(conn->write_buffer, conn->read_buffer, n);
  conn->write_buffer_len = n;
  epoll_mod(fd, EPOLLOUT, conn);
}
static void write_callback(int fd, connection_t *conn) {
  int n = write(fd, conn->write_buffer, conn->write_buffer_len);
  if (n < 0) {
    perror("write");
    connector_free(conn);
    return;
  }
  if (n == 0) {
    printf("Client closed connection\n");
    connector_free(conn);
    return;
  }
  printf("Sent: %.*s\n", n, conn->write_buffer);
  conn->write_buffer_len = 0;
  epoll_mod(fd, EPOLLIN, conn);
}
static void accept_callback(int fd, connection_t *conn) {
  struct sockaddr_in client_addr;
  socklen_t client_len = sizeof(client_addr);
  int client_fd = accept(fd, (struct sockaddr *)&client_addr, &client_len);
  if (client_fd == -1) {
    perror("accept");
    return;
  }
  connection_t *client_conn = connection_new(client_fd);
  if (!client_conn) {
    close(client_fd);
    return;
  }
  epoll_add(client_fd, EPOLLIN, client_conn);
}
int main(int argc, char *argv[]) {
  g_epoll_fd = epoll_create1(0);
  if (g_epoll_fd == -1) {
    perror("epoll_create1");
    return -1;
  }
  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd == -1) {
    perror("socket");
    return -1;
  }
  struct sockaddr_in server_addr;
  bzero(&server_addr, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
  server_addr.sin_port = htons(SERVER_PORT);
  int opt = 1;
  if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) ==
      -1) {
    perror("setsockopt");
    return -1;
  }
  if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) ==
      -1) {
    perror("bind");
    return -1;
  }
  if (listen(server_fd, SOMAXCONN) == -1) {
    perror("listen");
    return -1;
  }
  connection_t *server_conn = connection_new(server_fd);
  if (!server_conn) {
    perror("connection_new");
    return -1;
  }
  server_conn->is_listening = 1;
  epoll_add(server_fd, EPOLLIN, server_conn);
  while (1) {
    struct epoll_event events[10];
    int n = epoll_wait(g_epoll_fd, events, 10, -1);
    if (n == -1) {
      perror("epoll_wait");
      break;
    }
    for (int i = 0; i < n; i++) {
      connection_t *conn = (connection_t *)events[i].data.ptr;
      if (events[i].events & EPOLLIN) {
        conn->read_cb(conn->fd, conn);
      }
      if (events[i].events & EPOLLOUT) {
        conn->write_cb(conn->fd, conn);
      }
    }
  }
  close(server_fd);
  close(g_epoll_fd);
  return 0;
}