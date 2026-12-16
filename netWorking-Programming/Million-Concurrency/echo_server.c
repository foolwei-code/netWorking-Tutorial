/*
 * echo_server.c — 单线程 epoll(ET) 百万并发回显服务器
 *
 * 设计要点：
 *   1. 一个线程、一个 epoll 实例，监听 port_base .. port_base+port_count-1 多个端口；
 *   2. 连接表不再用固定大小数组，而是按 fd 分块动态分配：
 *         块号 = fd >> 10，块内偏移 = fd & 1023
 *      每块 1024 个连接项，用到哪块分配哪块，指针地址稳定，可被 epoll_data.ptr 直接引用；
 *   3. 所有 fd 非阻塞 + EPOLLET：listen fd 循环 accept 到 EAGAIN，client fd 循环 recv/send 到 EAGAIN；
 *   4. 每接入 1000 个连接打印一次累计连接数、当前 fd 和耗时，便于压测时观察斜率；
 *   5. 启动时把 RLIMIT_NOFILE 的软限制抬到硬限制，并打印出来。
 *
 * 编译: gcc -Wall -Wextra -Werror -O2 -o echo_server echo_server.c
 * 运行: ./echo_server [port_base=2048] [port_count=20]
 */
#define _GNU_SOURCE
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
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#define MAX_EVENTS      1024
#define BLOCK_SHIFT     10
#define BLOCK_SIZE      (1 << BLOCK_SHIFT)   /* 1024 个连接项 / 块 */
#define BLOCK_MASK      (BLOCK_SIZE - 1)
#define RBUF_SIZE       1024
#define WBUF_SIZE       1024
#define MAX_PORTS       64
#define DEFAULT_PORT    2048
#define DEFAULT_PORTS   20
#define LISTEN_BACKLOG  4096
#define REPORT_EVERY    1000

enum conn_type { CONN_LISTEN = 0, CONN_CLIENT = 1 };

typedef struct conn_item {
    int  fd;
    int  type;
    int  events;        /* 当前注册在 epoll 上的事件掩码，避免重复 epoll_ctl */
    int  peer_closed;   /* recv() 返回 0：对端不再发送，等 wbuf 发完再关 */
    int  rlen;          /* rbuf 中本次 recv 到的字节数 */
    int  wlen;          /* wbuf 中待发送的总字节数 */
    int  wpos;          /* wbuf 中已经发出去的字节数 */
    char rbuf[RBUF_SIZE];
    char wbuf[WBUF_SIZE];
} conn_item_t;

typedef struct conn_block {
    conn_item_t items[BLOCK_SIZE];
} conn_block_t;

static conn_block_t **g_blocks;     /* 块指针数组，按需扩容 */
static int            g_block_cap;
static long           g_connections; /* 累计接入连接数 */
static long           g_closed;      /* 累计关闭连接数 */
static struct timeval g_tv_begin;
static double         g_last_report_ms;

static double elapsed_ms(void)
{
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (double)(tv.tv_sec - g_tv_begin.tv_sec) * 1000.0
         + (double)(tv.tv_usec - g_tv_begin.tv_usec) / 1000.0;
}

/* ---------- 分块连接表：块号 = fd >> 10，偏移 = fd & 1023 ---------- */

static conn_block_t *block_alloc(void)
{
    conn_block_t *b = calloc(1, sizeof(*b));
    if (!b) return NULL;
    for (int i = 0; i < BLOCK_SIZE; i++) b->items[i].fd = -1;
    return b;
}

static conn_item_t *conn_get_or_alloc(int fd)
{
    int bi = fd >> BLOCK_SHIFT;
    if (bi >= g_block_cap) {
        int ncap = g_block_cap ? g_block_cap : 16;
        while (ncap <= bi) ncap *= 2;
        conn_block_t **nb = realloc(g_blocks, (size_t)ncap * sizeof(*nb));
        if (!nb) return NULL;
        memset(nb + g_block_cap, 0, (size_t)(ncap - g_block_cap) * sizeof(*nb));
        g_blocks = nb;
        g_block_cap = ncap;
    }
    if (!g_blocks[bi]) {
        g_blocks[bi] = block_alloc();
        if (!g_blocks[bi]) return NULL;
    }
    return &g_blocks[bi]->items[fd & BLOCK_MASK];
}

/* ---------- epoll 与连接生命周期 ---------- */

static void conn_set_events(int epfd, conn_item_t *it, int events)
{
    if (it->events == events) return;
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = (uint32_t)events;
    ev.data.ptr = it;
    if (epoll_ctl(epfd, EPOLL_CTL_MOD, it->fd, &ev) < 0) {
        perror("epoll_ctl MOD");
        return;
    }
    it->events = events;
}

static void conn_close(int epfd, conn_item_t *it)
{
    if (it->events) epoll_ctl(epfd, EPOLL_CTL_DEL, it->fd, NULL);
    close(it->fd);
    it->fd = -1;
    it->events = 0;
    it->peer_closed = 0;
    it->rlen = it->wlen = it->wpos = 0;
    g_closed++;
}

/*
 * 把 wbuf[wpos, wlen) 尽量发出去。
 * 返回 1: 对端已关闭且数据全部发完，调用方应关闭连接
 * 返回 0: 还有剩余（已挂 EPOLLOUT）或全部发完且连接继续
 * 返回 -1: 出错，调用方应关闭连接
 */
static int conn_flush(int epfd, conn_item_t *it)
{
    while (it->wpos < it->wlen) {
        ssize_t n = send(it->fd, it->wbuf + it->wpos,
                         (size_t)(it->wlen - it->wpos), MSG_NOSIGNAL);
        if (n > 0) {
            it->wpos += (int)n;
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            /* 写缓冲满：暂停监听 EPOLLIN，形成背压 */
            conn_set_events(epfd, it, EPOLLOUT | EPOLLET | EPOLLRDHUP);
            return 0;
        }
        return -1;
    }
    it->wlen = it->wpos = 0;
    if (it->peer_closed) return 1;
    conn_set_events(epfd, it, EPOLLIN | EPOLLET | EPOLLRDHUP);
    return 0;
}

/*
 * 读回调：循环 recv 到 EAGAIN；每读到一段就追加进 wbuf 并尝试回显。
 * 返回 1 表示连接该关了。
 */
static int conn_read(int epfd, conn_item_t *it)
{
    for (;;) {
        int stop = 0;   /* 1 = 已经读到 EAGAIN 或对端 FIN，本轮不用再读 */

        for (;;) {
            if (it->wlen == WBUF_SIZE) break;   /* wbuf 满，先去写 */
            size_t room = (size_t)(WBUF_SIZE - it->wlen);
            size_t want = room < RBUF_SIZE ? room : RBUF_SIZE;
            ssize_t n = recv(it->fd, it->rbuf, want, 0);
            if (n > 0) {
                memcpy(it->wbuf + it->wlen, it->rbuf, (size_t)n);
                it->wlen += (int)n;
                continue;
            }
            if (n == 0) { it->peer_closed = 1; stop = 1; break; }
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) { stop = 1; break; }
            return -1;
        }

        int rc = conn_flush(epfd, it);
        if (rc < 0) return -1;
        if (rc == 1) return 1;      /* 对端已关且回显发完 */
        if (stop) return 0;         /* 读侧已无数据：要么等 EPOLLIN，要么等 EPOLLOUT */
        if (it->wlen != 0) return 0;/* wbuf 没排空，等 EPOLLOUT */
        /* wbuf 满了但一轮就排空了：继续读，ET 不会再提醒 */
    }
}

static int conn_write(int epfd, conn_item_t *it)
{
    int rc = conn_flush(epfd, it);
    if (rc < 0) return -1;
    return rc;
}

static void accept_cb(int epfd, conn_item_t *listen_it)
{
    for (;;) {
        int cfd = accept4(listen_it->fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (cfd < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            if (errno == EMFILE || errno == ENFILE) {
                fprintf(stderr, "accept4: %s (fd 用完了，检查 ulimit -n / fs.file-max)\n",
                        strerror(errno));
            } else {
                perror("accept4");
            }
            break;
        }

        conn_item_t *it = conn_get_or_alloc(cfd);
        if (!it) {
            fprintf(stderr, "conn table: out of memory\n");
            close(cfd);
            break;
        }
        it->fd = cfd;
        it->type = CONN_CLIENT;
        it->events = 0;
        it->peer_closed = 0;
        it->rlen = it->wlen = it->wpos = 0;

        struct epoll_event ev;
        memset(&ev, 0, sizeof(ev));
        ev.events = EPOLLIN | EPOLLET | EPOLLRDHUP;
        ev.data.ptr = it;
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, cfd, &ev) < 0) {
            perror("epoll_ctl ADD");
            close(cfd);
            it->fd = -1;
            continue;
        }
        it->events = EPOLLIN | EPOLLET | EPOLLRDHUP;
        g_connections++;

        if (g_connections % REPORT_EVERY == 0) {
            double ms = elapsed_ms();
            printf("connections: %ld, sockfd: %d, elapsed: %.0f ms (+%.0f ms / %d)\n",
                   g_connections, cfd, ms, ms - g_last_report_ms, REPORT_EVERY);
            fflush(stdout);
            g_last_report_ms = ms;
        }
    }
}

/* ---------- 初始化 ---------- */

static int set_nonblock(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int create_listen_socket(int port)
{
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) { perror("socket"); return -1; }

    int on = 1;
    if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on)) < 0) {
        perror("setsockopt SO_REUSEADDR");
        close(fd);
        return -1;
    }
    if (set_nonblock(fd) < 0) { perror("fcntl"); close(fd); return -1; }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons((uint16_t)port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        fprintf(stderr, "bind %d: %s\n", port, strerror(errno));
        close(fd);
        return -1;
    }
    if (listen(fd, LISTEN_BACKLOG) < 0) {
        fprintf(stderr, "listen %d: %s\n", port, strerror(errno));
        close(fd);
        return -1;
    }
    return fd;
}

static void raise_nofile(void)
{
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) < 0) return;
    printf("nofile: soft=%llu hard=%llu\n",
           (unsigned long long)rl.rlim_cur, (unsigned long long)rl.rlim_max);
    if (rl.rlim_cur < rl.rlim_max) {
        rl.rlim_cur = rl.rlim_max;
        if (setrlimit(RLIMIT_NOFILE, &rl) == 0) {
            printf("nofile: raised soft limit to %llu\n", (unsigned long long)rl.rlim_cur);
        } else {
            perror("setrlimit");
        }
    }
}

int main(int argc, char *argv[])
{
    int port_base = DEFAULT_PORT;
    int port_count = DEFAULT_PORTS;
    if (argc >= 2) port_base = atoi(argv[1]);
    if (argc >= 3) port_count = atoi(argv[2]);
    if (port_base <= 0 || port_base > 65535 || port_count <= 0 ||
        port_count > MAX_PORTS || port_base + port_count - 1 > 65535) {
        fprintf(stderr, "usage: %s [port_base 1..65535] [port_count 1..%d]\n", argv[0], MAX_PORTS);
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);
    gettimeofday(&g_tv_begin, NULL);
    raise_nofile();

    int epfd = epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) { perror("epoll_create1"); return 1; }

    conn_item_t *listeners = calloc((size_t)port_count, sizeof(conn_item_t));
    if (!listeners) { perror("calloc"); return 1; }

    int ok = 0;
    for (int i = 0; i < port_count; i++) {
        int port = port_base + i;
        int lfd = create_listen_socket(port);
        if (lfd < 0) continue;
        conn_item_t *it = &listeners[i];
        it->fd = lfd;
        it->type = CONN_LISTEN;
        it->events = EPOLLIN | EPOLLET;
        struct epoll_event ev;
        memset(&ev, 0, sizeof(ev));
        ev.events = EPOLLIN | EPOLLET;
        ev.data.ptr = it;
        if (epoll_ctl(epfd, EPOLL_CTL_ADD, lfd, &ev) < 0) {
            perror("epoll_ctl ADD listen");
            close(lfd);
            it->fd = -1;
            continue;
        }
        ok++;
    }
    if (ok == 0) {
        fprintf(stderr, "no listen socket created\n");
        return 1;
    }
    printf("echo_server: listening on %d..%d (%d ports), backlog=%d, rbuf=%d, wbuf=%d\n",
           port_base, port_base + ok - 1, ok, LISTEN_BACKLOG, RBUF_SIZE, WBUF_SIZE);
    fflush(stdout);

    struct epoll_event events[MAX_EVENTS];
    for (;;) {
        int n = epoll_wait(epfd, events, MAX_EVENTS, -1);
        if (n < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }
        for (int i = 0; i < n; i++) {
            conn_item_t *it = (conn_item_t *)events[i].data.ptr;
            uint32_t ev = events[i].events;

            if (it->type == CONN_LISTEN) {
                accept_cb(epfd, it);
                continue;
            }
            if (ev & EPOLLERR) {
                conn_close(epfd, it);
                continue;
            }
            int rc = 0;
            if (ev & (EPOLLIN | EPOLLRDHUP | EPOLLHUP)) rc = conn_read(epfd, it);
            if (rc == 0 && (ev & EPOLLOUT)) rc = conn_write(epfd, it);
            if (rc != 0) conn_close(epfd, it);
        }
    }
    return 0;
}
