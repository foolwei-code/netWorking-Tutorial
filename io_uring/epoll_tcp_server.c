/*
 * epoll_tcp_server.c —— 与 uring_tcp_server.c 对等的 epoll 回显服务器
 *
 * 单线程、非阻塞、水平触发（LT）。每个连接维护自己的读缓冲区与发送进度，
 * 发送不完时把 EPOLLOUT 打开，发完再关掉。
 * 用途：作为 io_uring 版本的对照组，用同一个客户端压测。
 *
 * 编译：gcc -O2 -Wall -Wextra -Werror -D_GNU_SOURCE epoll_tcp_server.c -o epoll_tcp_server
 * 用法：./epoll_tcp_server [port]   （默认 2048）
 */
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#define MAX_EVENTS 1024
#define BACKLOG 4096
#define BUF_SIZE 4096

typedef struct econn {
    int fd;
    char buf[BUF_SIZE];
    size_t len; /* 待发送字节数 */
    size_t off; /* 已发送字节数 */
} econn_t;

static volatile sig_atomic_t g_running = 1;
static unsigned long g_conns;
static unsigned long g_requests;
static unsigned long g_bytes;

static void on_signal(int sig)
{
    (void)sig;
    g_running = 0;
}

static void set_nonblock(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags >= 0) {
        (void)fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }
}

static void close_conn(int epfd, econn_t *c)
{
    epoll_ctl(epfd, EPOLL_CTL_DEL, c->fd, NULL);
    close(c->fd);
    free(c);
    g_conns--;
}

static void update_events(int epfd, econn_t *c)
{
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN | (c->off < c->len ? EPOLLOUT : 0);
    ev.data.ptr = c;
    epoll_ctl(epfd, EPOLL_CTL_MOD, c->fd, &ev);
}

/* 尽量把缓冲区里的数据发完；遇到 EAGAIN 就留着等 EPOLLOUT */
static int try_send(int epfd, econn_t *c)
{
    while (c->off < c->len) {
        ssize_t n = send(c->fd, c->buf + c->off, c->len - c->off, MSG_NOSIGNAL);
        if (n > 0) {
            c->off += (size_t)n;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            break;
        } else {
            close_conn(epfd, c);
            return -1;
        }
    }
    if (c->off >= c->len) {
        c->len = 0;
        c->off = 0;
    }
    return 0;
}

static int create_listen_socket(int port)
{
    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) {
        perror("socket");
        return -1;
    }
    int one = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons((uint16_t)port);
    if (bind(lfd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(lfd);
        return -1;
    }
    if (listen(lfd, BACKLOG) < 0) {
        perror("listen");
        close(lfd);
        return -1;
    }
    set_nonblock(lfd);
    return lfd;
}

int main(int argc, char **argv)
{
    int port = argc > 1 ? atoi(argv[1]) : 2048;
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);

    int lfd = create_listen_socket(port);
    if (lfd < 0) return 1;

    int epfd = epoll_create1(0);
    if (epfd < 0) {
        perror("epoll_create1");
        close(lfd);
        return 1;
    }

    /* 监听 socket 也放进 epoll，data.ptr == NULL 表示它是 listener */
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    ev.data.ptr = NULL;
    if (epoll_ctl(epfd, EPOLL_CTL_ADD, lfd, &ev) < 0) {
        perror("epoll_ctl add listen");
        close(epfd);
        close(lfd);
        return 1;
    }

    printf("epoll echo server listening on port %d\n", port);
    fflush(stdout);

    struct epoll_event events[MAX_EVENTS];
    while (g_running) {
        int nready = epoll_wait(epfd, events, MAX_EVENTS, 1000);
        if (nready < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }
        for (int i = 0; i < nready; i++) {
            if (events[i].data.ptr == NULL) {
                /* 监听 socket：循环 accept 直到 EAGAIN */
                for (;;) {
                    int cfd = accept(lfd, NULL, NULL);
                    if (cfd < 0) {
                        if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                            perror("accept");
                        }
                        break;
                    }
                    set_nonblock(cfd);
                    econn_t *c = calloc(1, sizeof(*c));
                    if (!c) {
                        close(cfd);
                        continue;
                    }
                    c->fd = cfd;
                    struct epoll_event cev;
                    memset(&cev, 0, sizeof(cev));
                    cev.events = EPOLLIN;
                    cev.data.ptr = c;
                    if (epoll_ctl(epfd, EPOLL_CTL_ADD, cfd, &cev) < 0) {
                        close(cfd);
                        free(c);
                        continue;
                    }
                    g_conns++;
                }
                continue;
            }

            econn_t *c = events[i].data.ptr;
            uint32_t evs = events[i].events;

            if (evs & (EPOLLERR | EPOLLHUP)) {
                close_conn(epfd, c);
                continue;
            }

            int closed = 0;
            if (evs & EPOLLIN) {
                ssize_t n = recv(c->fd, c->buf, sizeof(c->buf), 0);
                if (n > 0) {
                    g_requests++;
                    g_bytes += (unsigned long)n;
                    c->len = (size_t)n;
                    c->off = 0;
                } else if (n == 0) {
                    close_conn(epfd, c);
                    closed = 1;
                } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                    close_conn(epfd, c);
                    closed = 1;
                }
            }
            if (closed) continue;

            if (c->off < c->len) {
                if (try_send(epfd, c) < 0) continue;
            }
            update_events(epfd, c);
        }
    }

    printf("epoll echo server exit: conns=%lu requests=%lu bytes=%lu\n",
           g_conns, g_requests, g_bytes);
    close(epfd);
    close(lfd);
    return 0;
}
