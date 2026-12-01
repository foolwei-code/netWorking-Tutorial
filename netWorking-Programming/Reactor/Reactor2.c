/*
 * 单 Reactor 多线程模型
 *  - Main Reactor  : 负责 accept 新连接
 *  - Worker Threads: 各自拥有独立 epoll，处理已连接 socket 的读写
 */
#include <arpa/inet.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#define SERVER_PORT 8080
#define BUFFER_SIZE 1024
#define WORKER_COUNT 4
#define MAX_EVENTS 64

typedef struct connection connection_t;
typedef void (*handler_t)(int, connection_t *);

/* 前向声明 */
struct worker;
typedef struct worker worker_t;

struct connection {
  int fd;
  int is_listening; /* 是否是监听套接字 */
  char write_buffer[BUFFER_SIZE];
  char read_buffer[BUFFER_SIZE];
  int read_buffer_len;
  int write_buffer_len;
  handler_t read_cb;
  handler_t write_cb;
  handler_t accept_cb;
  worker_t *owner; /* 归属的 worker（用于 epoll_mod） */
};

struct worker {
  int id;
  int epoll_fd;
  pthread_t tid;
  int notify_fd; /* 用于主线程唤醒 worker 的 eventfd/pipe */
};

static worker_t g_workers[WORKER_COUNT];
static int g_next_worker = 0; /* round-robin 分配 */

/* ---------- 工具函数 ---------- */
static int epoll_add(int epoll_fd, int fd, uint32_t events, void *ptr) {
  struct epoll_event ev;
  bzero(&ev, sizeof(ev));
  ev.events = events;
  ev.data.ptr = ptr;
  return epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);
}

static int epoll_mod(int epoll_fd, int fd, uint32_t events, void *ptr) {
  struct epoll_event ev;
  bzero(&ev, sizeof(ev));
  ev.events = events;
  ev.data.ptr = ptr;
  return epoll_ctl(epoll_fd, EPOLL_CTL_MOD, fd, &ev);
}

static connection_t *connection_new(int fd) {
  connection_t *conn = (connection_t *)calloc(1, sizeof(connection_t));
  if (!conn)
    return NULL;
  conn->fd = fd;
  conn->owner = NULL;
  return conn;
}

static void connection_free(connection_t *conn) {
  if (!conn)
    return;
  if (conn->fd >= 0) {
    if (conn->owner) {
      epoll_ctl(conn->owner->epoll_fd, EPOLL_CTL_DEL, conn->fd, NULL);
    }
    close(conn->fd);
    conn->fd = -1;
  }
  free(conn);
}

/* ---------- 回调实现 ---------- */
static void read_callback(int fd, connection_t *conn) {
  int n = read(fd, conn->read_buffer, BUFFER_SIZE);
  if (n < 0) {
    perror("read");
    connection_free(conn);
    return;
  }
  if (n == 0) {
    printf("[worker %d] client closed\n", conn->owner->id);
    connection_free(conn);
    return;
  }
  conn->read_buffer_len = n;
  printf("[worker %d] recv: %.*s\n", conn->owner->id, n, conn->read_buffer);

  /* Echo 回写 */
  memcpy(conn->write_buffer, conn->read_buffer, n);
  conn->write_buffer_len = n;
  epoll_mod(conn->owner->epoll_fd, fd, EPOLLOUT, conn);
}

static void write_callback(int fd, connection_t *conn) {
  int n = write(fd, conn->write_buffer, conn->write_buffer_len);
  if (n < 0) {
    perror("write");
    connection_free(conn);
    return;
  }
  printf("[worker %d] sent: %.*s\n", conn->owner->id, n, conn->write_buffer);
  conn->write_buffer_len = 0;
  epoll_mod(conn->owner->epoll_fd, fd, EPOLLIN, conn);
}

/* 主线程 accept 使用（不是 worker 处理） */
static void accept_callback(int fd, connection_t *conn);

/* 主 reactor 只需处理监听套接字 */
static void listen_read_cb(int fd, connection_t *conn);

/* ---------- 任务队列（主线程 -> worker） ---------- */
/* 简化实现：用 eventfd 唤醒 worker，新连接 fd 通过锁保护的队列传递 */
#include <sys/eventfd.h>

typedef struct {
  int fd;
} accept_task_t;

#define TASK_QUEUE_SIZE 256

typedef struct {
  accept_task_t items[TASK_QUEUE_SIZE];
  int head, tail, count;
  pthread_mutex_t mutex;
} task_queue_t;

static task_queue_t g_task_queues[WORKER_COUNT];

static void task_queue_init(task_queue_t *q) {
  q->head = q->tail = q->count = 0;  // 初始化队列头、尾指针和计数器为0
  pthread_mutex_init(&q->mutex, NULL);
}

static int task_queue_push(task_queue_t *q, int fd) {
  int ret = 0;
  pthread_mutex_lock(&q->mutex);
  if (q->count < TASK_QUEUE_SIZE) {
    q->items[q->tail].fd = fd;
    q->tail = (q->tail + 1) % TASK_QUEUE_SIZE;
    q->count++;
  } else {
    ret = -1;
  }
  pthread_mutex_unlock(&q->mutex);
  return ret;
}

static int task_queue_pop(task_queue_t *q, int *fd) {
  int ret = 0;
  pthread_mutex_lock(&q->mutex);
  if (q->count > 0) {
    *fd = q->items[q->head].fd;
    q->head = (q->head + 1) % TASK_QUEUE_SIZE;
    q->count--;
  } else {
    ret = -1;
  }
  pthread_mutex_unlock(&q->mutex);
  return ret;
}

/* ---------- Worker 线程 ---------- */
static void *worker_thread(void *arg) {
  worker_t *w = (worker_t *)arg;
  printf("[worker %d] started, tid=%lu\n", w->id,
         (unsigned long)pthread_self());

  struct epoll_event events[MAX_EVENTS];
  while (1) {
    int n = epoll_wait(w->epoll_fd, events, MAX_EVENTS, -1);
    if (n < 0) {
      perror("epoll_wait");
      break;
    }
    for (int i = 0; i < n; i++) {
      connection_t *conn = (connection_t *)events[i].data.ptr;
      if (!conn)
        continue;

      /* 唤醒事件：处理主线程分派的新连接 */
      if (conn->fd == -1) {
        uint64_t val;
        read(w->notify_fd, &val, sizeof(val));
        int new_fd;
        while (task_queue_pop(&g_task_queues[w->id], &new_fd) == 0) {
          connection_t *c = connection_new(new_fd);
          c->owner = w;
          c->read_cb = read_callback;
          c->write_cb = write_callback;
          epoll_add(w->epoll_fd, new_fd, EPOLLIN, c);
          printf("[worker %d] adopted fd=%d\n", w->id, new_fd);
        }
        continue;
      }

      if (events[i].events & EPOLLIN)
        conn->read_cb(conn->fd, conn);
      if (events[i].events & EPOLLOUT)
        conn->write_cb(conn->fd, conn);
    }
  }
  return NULL;
}

/* ---------- 主 Reactor：accept 并分派 ---------- */
static int g_server_fd = -1;

static void listen_read_cb(int fd, connection_t *conn) {
  while (1) {
    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);
    int client_fd = accept(fd, (struct sockaddr *)&client_addr, &client_len);
    if (client_fd == -1) {
      /* 非阻塞模式下可能 EAGAIN，简单忽略 */
      break;
    }

    /* 设为非阻塞 */
    int flags = fcntl(client_fd, F_GETFL, 0);
    fcntl(client_fd, F_SETFL, flags | O_NONBLOCK);

    /* round-robin 分派 */
    int idx = g_next_worker++ % WORKER_COUNT;
    worker_t *w = &g_workers[idx];

    if (task_queue_push(&g_task_queues[idx], client_fd) != 0) {
      close(client_fd);
      continue;
    }
    /* 唤醒 worker */
    uint64_t one = 1;
    write(w->notify_fd, &one, sizeof(one));
  }
  (void)conn;
}

/* ---------- main ---------- */
int main(int argc, char *argv[]) {
  /* 1. 启动 worker 线程池 */
  for (int i = 0; i < WORKER_COUNT; i++) {
    worker_t *w = &g_workers[i];
    w->id = i;
    w->epoll_fd = epoll_create1(0);
    if (w->epoll_fd == -1) {
      perror("epoll_create1");
      return -1;
    }
    w->notify_fd = eventfd(0, EFD_NONBLOCK);
    if (w->notify_fd == -1) {
      perror("eventfd");
      return -1;
    }
    task_queue_init(&g_task_queues[i]);

    /* 注册唤醒 eventfd 到 worker 的 epoll，用 fd=-1 标记为 notify 事件 */
    connection_t *notify_conn = connection_new(-1);
    notify_conn->owner = w;
    notify_conn->read_cb = NULL; /* 由 worker 循环内特判 */
    notify_conn->write_cb = NULL;
    epoll_add(w->epoll_fd, w->notify_fd, EPOLLIN, notify_conn);

    pthread_create(&w->tid, NULL, worker_thread, w);
  }

  /* 2. 主 Reactor 监听 socket */
  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd == -1) {
    perror("socket");
    return -1;
  }
  g_server_fd = server_fd;

  int opt = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

  struct sockaddr_in server_addr;
  bzero(&server_addr, sizeof(server_addr));
  server_addr.sin_family = AF_INET;
  server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
  server_addr.sin_port = htons(SERVER_PORT);

  if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) ==
      -1) {
    perror("bind");
    return -1;
  }
  if (listen(server_fd, SOMAXCONN) == -1) {
    perror("listen");
    return -1;
  }

  int main_epoll_fd = epoll_create1(0);
  if (main_epoll_fd == -1) {
    perror("epoll_create1");
    return -1;
  }

  connection_t *listen_conn = connection_new(server_fd);
  listen_conn->is_listening = 1;
  listen_conn->read_cb = listen_read_cb;
  epoll_add(main_epoll_fd, server_fd, EPOLLIN, listen_conn);

  printf("Server listening on port %d, %d workers\n", SERVER_PORT,
         WORKER_COUNT);

  /* 3. 主循环：仅处理 accept */
  struct epoll_event events[MAX_EVENTS];
  while (1) {
    int n = epoll_wait(main_epoll_fd, events, MAX_EVENTS, -1);
    if (n < 0) {
      perror("epoll_wait");
      break;
    }
    for (int i = 0; i < n; i++) {
      connection_t *conn = (connection_t *)events[i].data.ptr;
      if (events[i].events & EPOLLIN)
        conn->read_cb(conn->fd, conn);
    }
  }

  close(main_epoll_fd);
  close(server_fd);
  return 0;
}