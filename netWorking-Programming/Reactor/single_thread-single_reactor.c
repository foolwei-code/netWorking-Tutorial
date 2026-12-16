/*
 * 单线程单 Reactor 模型
 * 一个线程、一个 epoll 负责全部事件：accept、read、write 都在这里完成
 */
#include <arpa/inet.h>
#include <errno.h>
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
#define MAX_EVENTS 10

typedef struct connection connection_t;
typedef void (*handler_t)(int, connection_t *);

struct connection {
  int fd;
  int is_listening; // 是否是监听套接字
  char read_buffer[BUFFER_SIZE];
  char write_buffer[BUFFER_SIZE];
  int read_buffer_len;
  int write_buffer_len;
  int write_offset; // 已经写出去多少字节（处理部分写）
  handler_t read_cb;
  handler_t write_cb;
  handler_t accept_cb;
};

static int g_epoll_fd = -1;

static void read_callback(int fd, connection_t *conn);
static void write_callback(int fd, connection_t *conn);
static void accept_callback(int fd, connection_t *conn);

static void set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1)
    return;
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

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
  connection_t *conn = (connection_t *)calloc(1, sizeof(connection_t));
  if (!conn)
    return NULL;
  conn->fd = fd;
  conn->read_cb = read_callback;
  conn->write_cb = write_callback;
  conn->accept_cb = accept_callback;
  return conn;
}

static void connection_free(connection_t *conn) {
  if (!conn)
    return;
  if (conn->fd >= 0) {
    epoll_ctl(g_epoll_fd, EPOLL_CTL_DEL, conn->fd, NULL);
    close(conn->fd);
    conn->fd = -1;
  }
  free(conn);
}

static void accept_callback(int fd, connection_t *conn) {
  (void)conn;
  while (1) {
    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);
    int client_fd = accept(fd, (struct sockaddr *)&client_addr, &client_len);
    if (client_fd == -1) {
      if (errno == EAGAIN || errno == EWOULDBLOCK)
        break;
      if (errno == EINTR)
        continue;
      perror("accept");
      break;
    }
    set_nonblocking(client_fd);

    connection_t *client_conn = connection_new(client_fd);
    if (!client_conn) {
      close(client_fd);
      continue;
    }
    if (epoll_add(client_fd, EPOLLIN, client_conn) == -1) {
      perror("epoll_add");
      connection_free(client_conn);
      continue;
    }
    printf("Accepted fd=%d from %s:%d\n", client_fd,
           inet_ntoa(client_addr.sin_addr), ntohs(client_addr.sin_port));
  }
}

static void read_callback(int fd, connection_t *conn) {
  if (conn->is_listening) {
    conn->accept_cb(fd, conn);
    return;
  }

  ssize_t n = read(fd, conn->read_buffer, BUFFER_SIZE);
  if (n < 0) {
    if (errno == EAGAIN || errno == EWOULDBLOCK)
      return;
    if (errno == EINTR)
      return;
    perror("read");
    connection_free(conn);
    return;
  }
  if (n == 0) {
    printf("Client closed connection\n");
    connection_free(conn);
    return;
  }

  conn->read_buffer_len = (int)n;
  printf("Received: %.*s\n", (int)n, conn->read_buffer);

  // 把回显数据放进写缓冲区，再把关心的事件从 EPOLLIN 切到 EPOLLOUT
  memcpy(conn->write_buffer, conn->read_buffer, (size_t)n);
  conn->write_buffer_len = (int)n;
  conn->write_offset = 0;
  epoll_mod(fd, EPOLLOUT, conn);
}

static void write_callback(int fd, connection_t *conn) {
  // 从上次写到的位置继续写：write 可能只写出去一部分
  ssize_t n = write(fd, conn->write_buffer + conn->write_offset,
                    conn->write_buffer_len - conn->write_offset);
  if (n < 0) {
    if (errno == EAGAIN || errno == EWOULDBLOCK)
      return; // 发送缓冲区满，等下次 EPOLLOUT
    if (errno == EINTR)
      return; // 被信号打断，重试
    perror("write");
    connection_free(conn);
    return;
  }
  conn->write_offset += (int)n;
  if (conn->write_offset < conn->write_buffer_len) {
    return; // 还没写完，继续等 EPOLLOUT
  }

  printf("Sent: %.*s\n", conn->write_buffer_len, conn->write_buffer);
  conn->write_buffer_len = 0;
  conn->write_offset = 0;
  epoll_mod(fd, EPOLLIN, conn); // 写完了，切回只关心可读
}

int main(void) {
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
  set_nonblocking(server_fd); // accept 要循环到 EAGAIN，监听 fd 必须非阻塞

  connection_t *server_conn = connection_new(server_fd);
  if (!server_conn) {
    perror("connection_new");
    return -1;
  }
  server_conn->is_listening = 1;
  if (epoll_add(server_fd, EPOLLIN, server_conn) == -1) {
    perror("epoll_add");
    return -1;
  }

  printf("Single-thread single-Reactor server listening on %d\n", SERVER_PORT);

  struct epoll_event events[MAX_EVENTS];
  while (1) {
    int n = epoll_wait(g_epoll_fd, events, MAX_EVENTS, -1);
    if (n < 0) {
      if (errno == EINTR)
        continue; // 被信号打断，继续等
      perror("epoll_wait");
      break;
    }
    for (int i = 0; i < n; i++) {
      connection_t *conn = (connection_t *)events[i].data.ptr;
      uint32_t ev = events[i].events;
      // 一个连接同一时刻只关心 EPOLLIN 或 EPOLLOUT 之一，用 else if 避免
      // read_cb 释放 conn 之后再去碰 write_cb
      if (ev & EPOLLIN) {
        conn->read_cb(conn->fd, conn);
      } else if (ev & EPOLLOUT) {
        conn->write_cb(conn->fd, conn);
      } else if (ev & (EPOLLERR | EPOLLHUP)) {
        connection_free(conn);
      }
    }
  }

  close(server_fd);
  close(g_epoll_fd);
  return 0;
}