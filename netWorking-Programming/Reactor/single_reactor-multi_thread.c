/*
 * 单 Reactor 多线程模型
 *  - Reactor 线程：唯一持有 epoll，负责 accept / read / write 和事件分发
 *  - 业务线程池：只处理数据（这里把回显内容转成大写），不碰任何 socket 和 epoll
 *  - 结果通过 reply 队列 + eventfd 投递回 Reactor 线程，由 Reactor 线程写回客户端
 */
#include <arpa/inet.h>
#include <ctype.h>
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
#define MAX_EVENTS 64
#define WORKER_COUNT 4
#define QUEUE_SIZE 1024

typedef struct connection connection_t;
typedef void (*handler_t)(int fd, connection_t *conn);

struct connection {
  int fd;
  int is_listening;   /* 是否是监听套接字 */
  char read_buffer[BUFFER_SIZE];
  char write_buffer[BUFFER_SIZE];
  int read_buffer_len;
  int write_buffer_len;
  int write_offset;   /* 已经写出去多少字节（处理部分写） */
  int in_flight;      /* 是否有一个任务正在业务线程里处理 */
  int close_pending;  /* 处理期间连接出错，等结果回来再释放 */
  handler_t read_cb;
  handler_t write_cb;
  handler_t accept_cb;
};

/* 业务任务：Reactor -> worker，conn 只作为不透明的回传凭据，worker 不解引用 */
typedef struct task {
  connection_t *conn;
  int fd;
  char data[BUFFER_SIZE];
  int len;
} task_t;

/* 处理结果：worker -> Reactor */
typedef struct reply {
  connection_t *conn;
  int fd;
  char data[BUFFER_SIZE];
  int len;
} reply_t;

/* 任务队列：Reactor 生产，worker 消费（互斥锁 + 条件变量） */
typedef struct task_queue {
  task_t items[QUEUE_SIZE];
  int head, tail, count;
  pthread_mutex_t mutex;
  pthread_cond_t not_empty;
} task_queue_t;

/* 结果队列：worker 生产，Reactor 消费（互斥锁；Reactor 靠 eventfd 被唤醒） */
typedef struct reply_queue {
  reply_t items[QUEUE_SIZE];
  int head, tail, count;
  pthread_mutex_t mutex;
  pthread_cond_t not_full;
} reply_queue_t;

static int g_epoll_fd = -1;
static int g_reply_eventfd = -1;
static task_queue_t g_task_queue;
static reply_queue_t g_reply_queue;
static pthread_t g_workers[WORKER_COUNT];

static void read_callback(int fd, connection_t *conn);
static void write_callback(int fd, connection_t *conn);
static void accept_callback(int fd, connection_t *conn);

/* ---------- 队列 ---------- */
static void task_queue_init(task_queue_t *q) {
  q->head = q->tail = q->count = 0;
  pthread_mutex_init(&q->mutex, NULL);
  pthread_cond_init(&q->not_empty, NULL);
}

/* Reactor 线程调用：队列满时不阻塞事件循环，返回 -1 由调用方关连接 */
static int task_queue_push(task_queue_t *q, const task_t *t) {
  pthread_mutex_lock(&q->mutex);
  if (q->count >= QUEUE_SIZE) {
    pthread_mutex_unlock(&q->mutex);
    return -1;
  }
  q->items[q->tail] = *t;
  q->tail = (q->tail + 1) % QUEUE_SIZE;
  q->count++;
  pthread_cond_signal(&q->not_empty);
  pthread_mutex_unlock(&q->mutex);
  return 0;
}

/* worker 调用：没有任务就睡在条件变量上 */
static void task_queue_pop(task_queue_t *q, task_t *t) {
  pthread_mutex_lock(&q->mutex);
  while (q->count == 0) {
    pthread_cond_wait(&q->not_empty, &q->mutex);
  }
  *t = q->items[q->head];
  q->head = (q->head + 1) % QUEUE_SIZE;
  q->count--;
  pthread_mutex_unlock(&q->mutex);
}

static void reply_queue_init(reply_queue_t *q) {
  q->head = q->tail = q->count = 0;
  pthread_mutex_init(&q->mutex, NULL);
  pthread_cond_init(&q->not_full, NULL);
}

/* worker 调用：结果队列满时等待，绝不丢结果 */
static void reply_queue_push(reply_queue_t *q, const reply_t *r) {
  pthread_mutex_lock(&q->mutex);
  while (q->count >= QUEUE_SIZE) {
    pthread_cond_wait(&q->not_full, &q->mutex);
  }
  q->items[q->tail] = *r;
  q->tail = (q->tail + 1) % QUEUE_SIZE;
  q->count++;
  pthread_mutex_unlock(&q->mutex);
}

/* Reactor 线程调用：一次取空，非阻塞 */
static int reply_queue_pop(reply_queue_t *q, reply_t *r) {
  pthread_mutex_lock(&q->mutex);
  if (q->count == 0) {
    pthread_mutex_unlock(&q->mutex);
    return -1;
  }
  *r = q->items[q->head];
  q->head = (q->head + 1) % QUEUE_SIZE;
  q->count--;
  pthread_cond_signal(&q->not_full);
  pthread_mutex_unlock(&q->mutex);
  return 0;
}

/* ---------- epoll / socket 辅助 ---------- */
static void set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1) return;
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

/* ---------- 连接生命周期（只在 Reactor 线程里操作） ---------- */
static connection_t *connection_new(int fd) {
  connection_t *conn = (connection_t *)calloc(1, sizeof(connection_t));
  if (!conn) return NULL;
  conn->fd = fd;
  conn->read_cb = read_callback;
  conn->write_cb = write_callback;
  conn->accept_cb = accept_callback;
  return conn;
}

static void connection_free(connection_t *conn) {
  if (!conn) return;
  if (conn->fd >= 0) {
    epoll_ctl(g_epoll_fd, EPOLL_CTL_DEL, conn->fd, NULL);
    close(conn->fd);
    conn->fd = -1;
  }
  free(conn);
}

/* ---------- Reactor 回调 ---------- */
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
    printf("[reactor] accepted fd=%d from %s:%d\n", client_fd,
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
    if (errno == EAGAIN || errno == EWOULDBLOCK) return;
    if (errno == EINTR) return;
    perror("read");
    connection_free(conn);
    return;
  }
  if (n == 0) {
    printf("[reactor] client closed fd=%d\n", fd);
    connection_free(conn);
    return;
  }

  conn->read_buffer_len = (int)n;
  printf("[reactor] recv fd=%d: %.*s\n", fd, (int)n, conn->read_buffer);

  /* 打包成任务交给业务线程池；worker 只拿到数据副本，不碰连接对象 */
  task_t task;
  memset(&task, 0, sizeof(task));
  task.conn = conn;
  task.fd = fd;
  memcpy(task.data, conn->read_buffer, (size_t)n);
  task.len = (int)n;
  if (task_queue_push(&g_task_queue, &task) != 0) {
    fprintf(stderr, "[reactor] task queue full, close fd=%d\n", fd);
    connection_free(conn);
    return;
  }

  /* 一个连接同一时刻只允许一个任务在飞：处理期间摘掉 EPOLLIN，形成天然背压 */
  conn->in_flight = 1;
  epoll_mod(fd, 0, conn);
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
  if (conn->write_offset < conn->write_buffer_len) {
    return; /* 还没写完，继续等 EPOLLOUT */
  }

  printf("[reactor] sent fd=%d: %.*s\n", fd, conn->write_buffer_len,
         conn->write_buffer);
  conn->write_buffer_len = 0;
  conn->write_offset = 0;
  epoll_mod(fd, EPOLLIN, conn); /* 写完了，重新关心可读 */
}

/* ---------- Reactor 线程：处理 worker 投递回来的结果 ---------- */
static void handle_replies(void) {
  uint64_t val;
  while (read(g_reply_eventfd, &val, sizeof(val)) > 0) {
    /* drain eventfd，把计数器清零 */
  }

  reply_t reply;
  while (reply_queue_pop(&g_reply_queue, &reply) == 0) {
    connection_t *conn = reply.conn;
    conn->in_flight = 0;

    if (conn->close_pending) {
      /* 任务处理期间连接已经出错：结果丢弃，现在才真正释放连接 */
      printf("[reactor] fd=%d closed while processing, drop reply\n", reply.fd);
      connection_free(conn);
      continue;
    }

    memcpy(conn->write_buffer, reply.data, (size_t)reply.len);
    conn->write_buffer_len = reply.len;
    conn->write_offset = 0;
    printf("[reactor] got reply fd=%d: %.*s\n", reply.fd, reply.len,
           reply.data);
    if (epoll_mod(conn->fd, EPOLLOUT, conn) == -1) {
      perror("epoll_mod");
      connection_free(conn);
    }
  }
}

/* ---------- 业务线程：只算，不碰 socket / epoll ---------- */
static void *worker_thread(void *arg) {
  int id = (int)(intptr_t)arg;
  printf("[worker %d] started, tid=%lu\n", id, (unsigned long)pthread_self());

  while (1) {
    task_t task;
    task_queue_pop(&g_task_queue, &task); /* 没任务就睡在条件变量上 */

    /* 业务逻辑：把回显内容转成大写（演示用，真实场景里是解码/查库/计算） */
    reply_t reply;
    memset(&reply, 0, sizeof(reply));
    reply.conn = task.conn;
    reply.fd = task.fd;
    reply.len = task.len;
    for (int i = 0; i < task.len; i++) {
      reply.data[i] = (char)toupper((unsigned char)task.data[i]);
    }
    printf("[worker %d] computed fd=%d: %.*s\n", id, task.fd, task.len,
           task.data);

    reply_queue_push(&g_reply_queue, &reply);

    /* 先入队，再按门铃叫醒阻塞在 epoll_wait 上的 Reactor 线程 */
    uint64_t one = 1;
    ssize_t n = write(g_reply_eventfd, &one, sizeof(one));
    (void)n;
  }
  return NULL;
}

int main(void) {
  task_queue_init(&g_task_queue);
  reply_queue_init(&g_reply_queue);

  g_epoll_fd = epoll_create1(0);
  if (g_epoll_fd == -1) {
    perror("epoll_create1");
    return -1;
  }
  g_reply_eventfd = eventfd(0, EFD_NONBLOCK);
  if (g_reply_eventfd == -1) {
    perror("eventfd");
    return -1;
  }

  /* 1. 启动业务线程池 */
  for (int i = 0; i < WORKER_COUNT; i++) {
    if (pthread_create(&g_workers[i], NULL, worker_thread,
                       (void *)(intptr_t)i) != 0) {
      perror("pthread_create");
      return -1;
    }
  }

  /* 2. 监听 socket（非阻塞） */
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

  /* 3. 注册监听 fd 和用于接收 worker 结果的 eventfd */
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

  connection_t *notify_conn = connection_new(-1); /* fd = -1 作为门铃哨兵 */
  if (!notify_conn) {
    perror("connection_new");
    return -1;
  }
  if (epoll_add(g_reply_eventfd, EPOLLIN, notify_conn) == -1) {
    perror("epoll_add");
    return -1;
  }

  printf("Single-Reactor multi-thread server listening on %d, %d workers\n",
         SERVER_PORT, WORKER_COUNT);

  /* 4. Reactor 主循环 */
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
      if (!conn) continue;
      uint32_t ev = events[i].events;

      if (conn->fd == -1) { /* 门铃：worker 有结果回来了 */
        handle_replies();
        continue;
      }

      if (ev & EPOLLIN) {
        conn->read_cb(conn->fd, conn);
      } else if (ev & EPOLLOUT) {
        conn->write_cb(conn->fd, conn);
      } else if (ev & (EPOLLERR | EPOLLHUP)) {
        if (conn->in_flight) {
          /* 任务还在 worker 手里，不能现在 free：摘掉 fd，等结果回来再释放 */
          epoll_ctl(g_epoll_fd, EPOLL_CTL_DEL, conn->fd, NULL);
          conn->close_pending = 1;
        } else {
          connection_free(conn);
        }
      }
    }
  }

  close(server_fd);
  close(g_reply_eventfd);
  close(g_epoll_fd);
  return 0;
}
