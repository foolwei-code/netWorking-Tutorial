/*
 * 主从 Reactor 多线程模型（多 Reactor 多线程）
 *  - Main Reactor  : 主线程，只负责 accept 新连接
 *  - Sub Reactors  : WORKER_COUNT 个 worker 线程，各自拥有独立 epoll，
 *                    处理已连接 socket 的读写
 *  - 主线程通过「任务队列 + eventfd」把新连接投递给某个 worker
 */
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#define SERVER_PORT 8080
#define BUFFER_SIZE 1024
#define WORKER_COUNT 4
#define QUEUE_SIZE 1024
#define MAX_EVENTS 64

typedef struct connection connection_t;
typedef void (*handler_t)(int fd, connection_t *conn);

struct worker;
typedef struct worker worker_t;

/* ---------- 连接对象 ---------- */
struct connection {
  int fd;
  int is_listening;  /* 是否是监听套接字 */
  char read_buffer[BUFFER_SIZE];
  char write_buffer[BUFFER_SIZE];
  int read_buffer_len;
  int write_buffer_len;
  int write_offset;  /* 已经写出去多少字节（处理部分写） */
  handler_t read_cb;
  handler_t write_cb;
  handler_t accept_cb;
  worker_t *owner;   /* 归属的 worker，主 Reactor 上的连接为 NULL */
};

/* ---------- Worker ---------- */
struct worker {
  int id;
  int epoll_fd;      /* 该 worker 私有的 epoll */
  pthread_t tid;
  int notify_fd;     /* eventfd，主线程投递新 fd 后唤醒 worker */
};

/* ---------- 任务队列：存放待 worker 接管的新连接 fd ---------- */
typedef struct task_queue {
  int fd[QUEUE_SIZE];
  int head;
  int tail;
  int count;
  pthread_mutex_t lock;
} task_queue_t;

static worker_t g_workers[WORKER_COUNT];
static task_queue_t g_task_queues[WORKER_COUNT];
static int g_next_worker = 0; /* round-robin 选择下一个 worker */

static int g_epoll_fd = -1; /* 主 Reactor 的 epoll */

/* ---------- 任务队列实现 ---------- */
static void task_queue_init(task_queue_t *q) {
  q->head = q->tail = q->count = 0;
  pthread_mutex_init(&q->lock, NULL);
}

static int task_queue_push(task_queue_t *q, int fd) {
  pthread_mutex_lock(&q->lock);
  if (q->count >= QUEUE_SIZE) {
    pthread_mutex_unlock(&q->lock);
    return -1;
  }
  q->fd[q->tail] = fd;
  q->tail = (q->tail + 1) % QUEUE_SIZE;
  q->count++;
  pthread_mutex_unlock(&q->lock);
  return 0;
}

static int task_queue_pop(task_queue_t *q, int *fd) {
  pthread_mutex_lock(&q->lock);
  if (q->count == 0) {
    pthread_mutex_unlock(&q->lock);
    return -1;
  }
  *fd = q->fd[q->head];
  q->head = (q->head + 1) % QUEUE_SIZE;
  q->count--;
  pthread_mutex_unlock(&q->lock);
  return 0;
}

/* ---------- epoll 辅助 ---------- */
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

static void set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1) return;
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

/* 该连接注册在哪个 epoll 上：worker 连接用 worker 自己的 epoll，否则用主 epoll */
static int conn_epoll_fd(connection_t *conn) {
  return conn->owner ? conn->owner->epoll_fd : g_epoll_fd;
}

/* ---------- 连接生命周期 ---------- */
static connection_t *connection_new(int fd) {
  connection_t *conn = (connection_t *)calloc(1, sizeof(connection_t));
  if (!conn) return NULL;
  conn->fd = fd;
  return conn;
}

static void connection_free(connection_t *conn) {
  if (!conn) return;
  if (conn->fd >= 0) {
    epoll_ctl(conn_epoll_fd(conn), EPOLL_CTL_DEL, conn->fd, NULL);
    close(conn->fd);
    conn->fd = -1;
  }
  free(conn);
}

/* ---------- 连接回调 ---------- */
static void read_callback(int fd, connection_t *conn) {
  if (conn->is_listening) {
    conn->accept_cb(fd, conn);
    return;
  }

  ssize_t n = read(fd, conn->read_buffer, BUFFER_SIZE);
  if (n < 0) {
    if (errno == EAGAIN || errno == EWOULDBLOCK) return;
    if (errno == EINTR) return;
    perror("read");
    connection_free(conn);
    return;
  }
  if (n == 0) {
    printf("[worker %d] client closed fd=%d\n", conn->owner->id, fd);
    connection_free(conn);
    return;
  }

  conn->read_buffer_len = (int)n;
  printf("[worker %d] recv fd=%d: %.*s\n", conn->owner->id, fd, (int)n,
         conn->read_buffer);

  /* echo 回去：填好写缓冲区，把关心的事件切到 EPOLLOUT */
  memcpy(conn->write_buffer, conn->read_buffer, (size_t)n);
  conn->write_buffer_len = (int)n;
  conn->write_offset = 0;
  epoll_mod(conn_epoll_fd(conn), fd, EPOLLOUT, conn);
}

static void write_callback(int fd, connection_t *conn) {
  ssize_t n = write(fd, conn->write_buffer + conn->write_offset,
                    conn->write_buffer_len - conn->write_offset);
  if (n < 0) {
    if (errno == EAGAIN || errno == EWOULDBLOCK) return;
    if (errno == EINTR) return;
    perror("write");
    connection_free(conn);
    return;
  }
  conn->write_offset += (int)n;
  if (conn->write_offset < conn->write_buffer_len) return; /* 还没写完 */

  printf("[worker %d] sent fd=%d: %.*s\n", conn->owner->id, fd,
         conn->write_buffer_len, conn->write_buffer);
  conn->write_buffer_len = 0;
  conn->write_offset = 0;
  epoll_mod(conn_epoll_fd(conn), fd, EPOLLIN, conn);
}

/* 主 Reactor：accept 后 round-robin 投递给某个 worker */
static void accept_callback(int fd, connection_t *conn) {
  (void)conn;
  while (1) {
    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);
    int client_fd = accept(fd, (struct sockaddr *)&client_addr, &client_len);
    if (client_fd == -1) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) break;
      if (errno == EINTR) continue;
      perror("accept");
      break;
    }
    set_nonblocking(client_fd);

    int idx = g_next_worker++ % WORKER_COUNT;
    if (task_queue_push(&g_task_queues[idx], client_fd) != 0) {
      fprintf(stderr, "worker %d queue full, drop fd=%d\n", idx, client_fd);
      close(client_fd);
      continue;
    }

    /* 先入队，再敲门：唤醒对应 worker，让它接管这个新连接 */
    uint64_t one = 1;
    ssize_t n = write(g_workers[idx].notify_fd, &one, sizeof(one));
    (void)n;

    printf("[main] accepted fd=%d from %s:%d -> worker %d\n", client_fd,
           inet_ntoa(client_addr.sin_addr), ntohs(client_addr.sin_port), idx);
  }
}

/* ---------- Worker 线程 ---------- */
static void *worker_thread(void *arg) {
  worker_t *worker = (worker_t *)arg;
  printf("[worker %d] started, tid=%lu\n", worker->id,
         (unsigned long)pthread_self());

  /* 用栈上对象标识 wakeup 事件（fd = -1），注册到自己的 epoll */
  connection_t notify_conn;
  memset(&notify_conn, 0, sizeof(notify_conn));
  notify_conn.fd = -1;
  notify_conn.owner = worker;
  if (epoll_add(worker->epoll_fd, worker->notify_fd, EPOLLIN, &notify_conn) ==
      -1) {
    perror("epoll_add notify");
    return NULL;
  }

  struct epoll_event events[MAX_EVENTS];
  while (1) {
    int n = epoll_wait(worker->epoll_fd, events, MAX_EVENTS, -1);
    if (n < 0) {
      if (errno == EINTR) continue;
      perror("epoll_wait");
      break;
    }

    for (int i = 0; i < n; i++) {
      connection_t *conn = (connection_t *)events[i].data.ptr;
      if (!conn) continue;
      uint32_t ev = events[i].events;

      /* wakeup 事件：drain eventfd 并接管队列中的新连接 */
      if (conn->fd == -1) {
        uint64_t val;
        while (read(worker->notify_fd, &val, sizeof(val)) > 0) {
          /* drain */
        }

        int new_fd;
        while (task_queue_pop(&g_task_queues[worker->id], &new_fd) == 0) {
          connection_t *c = connection_new(new_fd);
          if (!c) {
            close(new_fd);
            continue;
          }
          c->owner = worker;
          c->read_cb = read_callback;
          c->write_cb = write_callback;
          c->accept_cb = NULL;
          if (epoll_add(worker->epoll_fd, new_fd, EPOLLIN, c) == -1) {
            perror("epoll_add");
            connection_free(c);
            continue;
          }
          printf("[worker %d] adopted fd=%d\n", worker->id, new_fd);
        }
        continue;
      }

      if (ev & EPOLLIN) {
        conn->read_cb(conn->fd, conn);
      } else if (ev & EPOLLOUT) {
        conn->write_cb(conn->fd, conn);
      } else if (ev & (EPOLLERR | EPOLLHUP)) {
        connection_free(conn);
      }
    }
  }
  return NULL;
}

int main(void) {
  /* 1. 初始化 worker 线程池 */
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
    if (pthread_create(&w->tid, NULL, worker_thread, w) != 0) {
      perror("pthread_create");
      return -1;
    }
  }

  /* 2. 主 Reactor 的 epoll */
  g_epoll_fd = epoll_create1(0);
  if (g_epoll_fd == -1) {
    perror("epoll_create1");
    return -1;
  }

  /* 3. 创建监听 socket（非阻塞） */
  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd == -1) {
    perror("socket");
    return -1;
  }

  int opt = 1;
  if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) ==
      -1) {
    perror("setsockopt");
    return -1;
  }
  set_nonblocking(server_fd);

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

  /* 4. 注册监听 socket */
  connection_t *server_conn = connection_new(server_fd);
  if (!server_conn) {
    perror("connection_new");
    return -1;
  }
  server_conn->is_listening = 1;
  server_conn->read_cb = read_callback;
  server_conn->accept_cb = accept_callback;
  if (epoll_add(g_epoll_fd, server_fd, EPOLLIN, server_conn) == -1) {
    perror("epoll_add");
    return -1;
  }

  printf("Main-Sub Reactor server listening on %d, %d workers\n", SERVER_PORT,
         WORKER_COUNT);

  /* 5. 主循环：只处理监听 fd */
  struct epoll_event events[MAX_EVENTS];
  while (1) {
    int n = epoll_wait(g_epoll_fd, events, MAX_EVENTS, -1);
    if (n < 0) {
      if (errno == EINTR) continue;
      perror("epoll_wait");
      break;
    }
    for (int i = 0; i < n; i++) {
      connection_t *conn = (connection_t *)events[i].data.ptr;
      if (events[i].events & EPOLLIN) conn->read_cb(conn->fd, conn);
    }
  }

  close(server_fd);
  close(g_epoll_fd);
  return 0;
}
