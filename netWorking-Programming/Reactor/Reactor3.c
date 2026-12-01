/*
 * 主从 Reactor 多线程模型 (muduo 风格简化版)
 *  - Main Reactor : 仅 accept，将 client_fd 投递给 sub reactor
 *  - Sub Reactors : N 个线程，各自 epoll，处理已连接 socket 的 IO
 */
#include <arpa/inet.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>
#include <errno.h>

#define SERVER_PORT   8080
#define BUFFER_SIZE   1024
#define SUB_REACTOR_COUNT 4
#define MAX_EVENTS    64
#define TASK_QUEUE_SIZE 256

typedef struct connection connection_t;
typedef void (*handler_t)(int, connection_t *);

struct sub_reactor;
typedef struct sub_reactor sub_reactor_t;

/* ---------- 连接对象 ---------- */
struct connection {
    int fd;
    char read_buffer[BUFFER_SIZE];
    char write_buffer[BUFFER_SIZE];
    int  read_buffer_len;
    int  write_buffer_len;
    handler_t read_cb;
    handler_t write_cb;
    sub_reactor_t *owner;   /* 归属的 sub reactor */
};

/* ---------- 子 Reactor ---------- */
struct sub_reactor {
    int id;
    int epoll_fd;
    int wakeup_fd;          /* eventfd，主线程投递新 fd 时唤醒 */
    pthread_t tid;
    pthread_mutex_t mutex;  /* 保护 pending_fds 队列 */
    int pending_fds[TASK_QUEUE_SIZE];
    int pending_head, pending_tail, pending_count;
};

static sub_reactor_t g_sub_reactors[SUB_REACTOR_COUNT];
static int g_next_sub = 0;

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

/* ---------- 连接生命周期 ---------- */
static connection_t *connection_new(int fd, sub_reactor_t *owner) {
    connection_t *conn = (connection_t *)calloc(1, sizeof(connection_t));
    if (!conn) return NULL;
    conn->fd = fd;
    conn->owner = owner;
    return conn;
}

static void connection_free(connection_t *conn) {
    if (!conn) return;
    if (conn->fd >= 0) {
        if (conn->owner)
            epoll_ctl(conn->owner->epoll_fd, EPOLL_CTL_DEL, conn->fd, NULL);
        close(conn->fd);
        conn->fd = -1;
    }
    free(conn);
}

/* ---------- 连接回调 ---------- */
static void read_callback(int fd, connection_t *conn) {
    int n = read(fd, conn->read_buffer, BUFFER_SIZE);
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) return;
        perror("read");
        connection_free(conn);
        return;
    }
    if (n == 0) {
        printf("[sub %d] client closed fd=%d\n", conn->owner->id, fd);
        connection_free(conn);
        return;
    }
    conn->read_buffer_len = n;
    printf("[sub %d] recv fd=%d: %.*s\n", conn->owner->id, fd, n, conn->read_buffer);

    memcpy(conn->write_buffer, conn->read_buffer, n);
    conn->write_buffer_len = n;
    epoll_mod(conn->owner->epoll_fd, fd, EPOLLOUT, conn);
}

static void write_callback(int fd, connection_t *conn) {
    int n = write(fd, conn->write_buffer, conn->write_buffer_len);
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK) return;
        perror("write");
        connection_free(conn);
        return;
    }
    printf("[sub %d] sent fd=%d: %.*s\n", conn->owner->id, fd, n, conn->write_buffer);
    conn->write_buffer_len = 0;
    epoll_mod(conn->owner->epoll_fd, fd, EPOLLIN, conn);
}

/* ---------- sub reactor：处理主线程投递的新连接 ---------- */
static void sub_reactor_handle_pending(sub_reactor_t *r) {
    uint64_t val;
    while (read(r->wakeup_fd, &val, sizeof(val)) > 0) { /* drain */ }

    pthread_mutex_lock(&r->mutex);
    while (r->pending_count > 0) {
        int new_fd = r->pending_fds[r->pending_head];
        r->pending_head = (r->pending_head + 1) % TASK_QUEUE_SIZE;
        r->pending_count--;
        pthread_mutex_unlock(&r->mutex);

        connection_t *c = connection_new(new_fd, r);
        c->read_cb = read_callback;
        c->write_cb = write_callback;
        epoll_add(r->epoll_fd, new_fd, EPOLLIN, c);
        printf("[sub %d] adopted fd=%d\n", r->id, new_fd);

        pthread_mutex_lock(&r->mutex);
    }
    pthread_mutex_unlock(&r->mutex);
}

/* ---------- sub reactor 线程入口 ---------- */
static void *sub_reactor_thread(void *arg) {
    sub_reactor_t *r = (sub_reactor_t *)arg;
    printf("[sub %d] started, tid=%lu\n", r->id, (unsigned long)pthread_self());

    /* wakeup_fd 注册到本 reactor 的 epoll 中
     * 用一个特殊 connection_t 指针标识（fd = -1 表示 wakeup） */
    connection_t *wakeup_conn = connection_new(-1, r);
    epoll_add(r->epoll_fd, r->wakeup_fd, EPOLLIN, wakeup_conn);

    struct epoll_event events[MAX_EVENTS];
    while (1) {
        int n = epoll_wait(r->epoll_fd, events, MAX_EVENTS, -1);
        if (n < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }
        for (int i = 0; i < n; i++) {
            connection_t *conn = (connection_t *)events[i].data.ptr;
            if (!conn) continue;

            /* wakeup 事件：处理 pending 新连接 */
            if (conn->fd == -1) {
                sub_reactor_handle_pending(r);
                continue;
            }

            if (events[i].events & EPOLLIN)  conn->read_cb(conn->fd, conn);
            if (events[i].events & EPOLLOUT) conn->write_cb(conn->fd, conn);
        }
    }
    return NULL;
}

/* ---------- 主 Reactor 投递新连接 ---------- */
static void sub_reactor_dispatch(int client_fd) {
    int idx = g_next_sub++ % SUB_REACTOR_COUNT;
    sub_reactor_t *r = &g_sub_reactors[idx];

    pthread_mutex_lock(&r->mutex);
    if (r->pending_count >= TASK_QUEUE_SIZE) {
        pthread_mutex_unlock(&r->mutex);
        fprintf(stderr, "sub %d queue full, drop fd=%d\n", r->id, client_fd);
        close(client_fd);
        return;
    }
    r->pending_fds[r->pending_tail] = client_fd;
    r->pending_tail = (r->pending_tail + 1) % TASK_QUEUE_SIZE;
    r->pending_count++;
    pthread_mutex_unlock(&r->mutex);

    /* 唤醒 sub reactor */
    uint64_t one = 1;
    ssize_t n = write(r->wakeup_fd, &one, sizeof(one));
    (void)n;
}

/* ---------- 主 Reactor：accept ---------- */
static connection_t *g_listen_conn;

static void main_read_cb(int fd, connection_t *conn) {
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

        printf("[main] accepted fd=%d from %s:%d\n", client_fd,
               inet_ntoa(client_addr.sin_addr), ntohs(client_addr.sin_port));

        sub_reactor_dispatch(client_fd);
    }
}

/* ---------- 初始化 ---------- */
static int start_sub_reactors(void) {
    for (int i = 0; i < SUB_REACTOR_COUNT; i++) {
        sub_reactor_t *r = &g_sub_reactors[i];
        r->id = i;
        r->epoll_fd = epoll_create1(0);
        if (r->epoll_fd == -1) { perror("epoll_create1"); return -1; }
        r->wakeup_fd = eventfd(0, EFD_NONBLOCK);
        if (r->wakeup_fd == -1) { perror("eventfd"); return -1; }
        r->pending_head = r->pending_tail = r->pending_count = 0;
        pthread_mutex_init(&r->mutex, NULL);

        if (pthread_create(&r->tid, NULL, sub_reactor_thread, r) != 0) {
            perror("pthread_create");
            return -1;
        }
    }
    return 0;
}

int main(int argc, char *argv[]) {
    /* 1. 启动 sub reactor 线程池 */
    if (start_sub_reactors() != 0) return -1;

    /* 2. 创建监听 socket（非阻塞） */
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == -1) { perror("socket"); return -1; }

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    set_nonblocking(server_fd);

    struct sockaddr_in server_addr;
    bzero(&server_addr, sizeof(server_addr));
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = htonl(INADDR_ANY);
    server_addr.sin_port = htons(SERVER_PORT);

    if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) == -1) {
        perror("bind"); return -1;
    }
    if (listen(server_fd, SOMAXCONN) == -1) { perror("listen"); return -1; }

    /* 3. 主 Reactor epoll */
    int main_epoll_fd = epoll_create1(0);
    if (main_epoll_fd == -1) { perror("epoll_create1"); return -1; }

    g_listen_conn = connection_new(server_fd, NULL);
    g_listen_conn->read_cb = main_read_cb;
    epoll_add(main_epoll_fd, server_fd, EPOLLIN, g_listen_conn);

    printf("Main-Sub Reactor server listening on %d, %d sub reactors\n",
           SERVER_PORT, SUB_REACTOR_COUNT);

    /* 4. 主循环：只处理监听 fd */
    struct epoll_event events[MAX_EVENTS];
    while (1) {
        int n = epoll_wait(main_epoll_fd, events, MAX_EVENTS, -1);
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

    close(main_epoll_fd);
    close(server_fd);
    return 0;
}