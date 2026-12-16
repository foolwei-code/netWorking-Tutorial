/*
 * uring_tcp_server.c —— 基于 liburing 的单线程异步回显服务器
 *
 * 与 epoll 版本最大的不同：没有 epoll_wait 之后"再 recv/send"的系统调用。
 * accept / recv / send / close 全部以 SQE 的形式放进提交队列，内核完成后
 * 把结果写进完成队列，用户态只做两件事：
 *   1) io_uring_submit_and_wait(&ring, 1)  提交并等至少一个完成事件
 *   2) 遍历 CQE，按 user_data 找回连接，根据状态投递下一个 SQE
 *
 * 连接状态机：
 *   ACCEPT(监听 socket) --res>=0--> 新连接 -> RECV
 *   RECV  --res>0--> SEND --发完--> RECV
 *   RECV  --res<=0--> CLOSE --完成--> free(conn)
 *   SEND  --res<=0--> CLOSE
 *
 * 编译：gcc -O2 -Wall -Wextra -Werror -D_GNU_SOURCE uring_tcp_server.c -luring -o uring_tcp_server
 * 用法：./uring_tcp_server [port]   （默认 9999）
 */
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <liburing.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define QUEUE_DEPTH 4096
#define BACKLOG 4096
#define BUF_SIZE 4096
/* 同时在途的 accept 数量：短连接场景下一次只挂一个 accept 会成为瓶颈 */
#define ACCEPT_BATCH 16

enum conn_type { CONN_LISTEN = 0, CONN_CLIENT = 1 };
enum conn_state { ST_ACCEPT, ST_RECV, ST_SEND, ST_CLOSE };

typedef struct conn_info {
    int fd;
    int type;
    int state;
    char buf[BUF_SIZE];
    size_t len; /* 本次待发送的字节数 */
    size_t off; /* 已发送的字节数 */
} conn_info_t;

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

/* SQ 满了就先提交一次，腾出空位 */
static struct io_uring_sqe *get_sqe(struct io_uring *ring)
{
    struct io_uring_sqe *sqe = io_uring_get_sqe(ring);
    if (!sqe) {
        int ret = io_uring_submit(ring);
        if (ret < 0) {
            fprintf(stderr, "io_uring_submit: %s\n", strerror(-ret));
            return NULL;
        }
        sqe = io_uring_get_sqe(ring);
    }
    return sqe;
}

static int post_accept(struct io_uring *ring, conn_info_t *li)
{
    struct io_uring_sqe *sqe = get_sqe(ring);
    if (!sqe) return -1;
    io_uring_prep_accept(sqe, li->fd, NULL, NULL, 0);
    io_uring_sqe_set_data(sqe, li);
    return 0;
}

static int post_recv(struct io_uring *ring, conn_info_t *c)
{
    struct io_uring_sqe *sqe = get_sqe(ring);
    if (!sqe) return -1;
    io_uring_prep_recv(sqe, c->fd, c->buf, sizeof(c->buf), 0);
    io_uring_sqe_set_data(sqe, c);
    return 0;
}

static int post_send(struct io_uring *ring, conn_info_t *c)
{
    struct io_uring_sqe *sqe = get_sqe(ring);
    if (!sqe) return -1;
    io_uring_prep_send(sqe, c->fd, c->buf + c->off, c->len - c->off, MSG_NOSIGNAL);
    io_uring_sqe_set_data(sqe, c);
    return 0;
}

static int post_close(struct io_uring *ring, conn_info_t *c)
{
    struct io_uring_sqe *sqe = get_sqe(ring);
    if (!sqe) return -1;
    io_uring_prep_close(sqe, c->fd);
    io_uring_sqe_set_data(sqe, c);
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
    int port = argc > 1 ? atoi(argv[1]) : 9999;
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);

    int lfd = create_listen_socket(port);
    if (lfd < 0) return 1;

    struct io_uring ring;
    int ret = io_uring_queue_init(QUEUE_DEPTH, &ring, 0);
    if (ret < 0) {
        fprintf(stderr, "io_uring_queue_init: %s\n", strerror(-ret));
        close(lfd);
        return 1;
    }

    /* 预先挂 ACCEPT_BATCH 个 accept，内核可以一次完成多个建连 */
    static conn_info_t listeners[ACCEPT_BATCH];
    for (int i = 0; i < ACCEPT_BATCH; i++) {
        memset(&listeners[i], 0, sizeof(listeners[i]));
        listeners[i].fd = lfd;
        listeners[i].type = CONN_LISTEN;
        listeners[i].state = ST_ACCEPT;
        if (post_accept(&ring, &listeners[i]) < 0) return 1;
    }

    printf("uring echo server listening on port %d (queue depth %d)\n", port, QUEUE_DEPTH);
    fflush(stdout);

    while (g_running) {
        ret = io_uring_submit_and_wait(&ring, 1);
        if (ret < 0) {
            if (ret == -EINTR) continue;
            fprintf(stderr, "io_uring_submit_and_wait: %s\n", strerror(-ret));
            break;
        }

        struct io_uring_cqe *cqe;
        unsigned head = 0, n = 0;
        io_uring_for_each_cqe(&ring, head, cqe) {
            n++;
            conn_info_t *c = (conn_info_t *)io_uring_cqe_get_data(cqe);
            int res = cqe->res;

            if (c->type == CONN_LISTEN) {
                if (res >= 0) {
                    set_nonblock(res);
                    conn_info_t *nc = calloc(1, sizeof(*nc));
                    if (!nc) {
                        close(res);
                    } else {
                        nc->fd = res;
                        nc->type = CONN_CLIENT;
                        nc->state = ST_RECV;
                        g_conns++;
                        if (post_recv(&ring, nc) < 0) {
                            free(nc);
                        }
                    }
                }
                /* 无论成功失败都要把 accept 重新挂上；失败常见 -ECONNABORTED */
                if (post_accept(&ring, c) < 0) break;
            } else {
                if (c->state == ST_RECV) {
                    if (res > 0) {
                        g_requests++;
                        g_bytes += (unsigned long)res;
                        c->len = (size_t)res;
                        c->off = 0;
                        c->state = ST_SEND;
                        if (post_send(&ring, c) < 0) {
                            c->state = ST_CLOSE;
                            post_close(&ring, c);
                        }
                    } else {
                        /* res == 0：对端关闭；res < 0：出错，都进入 CLOSE */
                        c->state = ST_CLOSE;
                        if (post_close(&ring, c) < 0) free(c);
                    }
                } else if (c->state == ST_SEND) {
                    if (res <= 0) {
                        c->state = ST_CLOSE;
                        if (post_close(&ring, c) < 0) free(c);
                    } else {
                        c->off += (size_t)res;
                        if (c->off < c->len) {
                            /* 短写：把剩下的字节继续发 */
                            if (post_send(&ring, c) < 0) {
                                c->state = ST_CLOSE;
                                post_close(&ring, c);
                            }
                        } else {
                            c->state = ST_RECV;
                            if (post_recv(&ring, c) < 0) {
                                c->state = ST_CLOSE;
                                post_close(&ring, c);
                            }
                        }
                    }
                } else { /* ST_CLOSE：close 的 CQE 回来，连接结构体才能释放 */
                    free(c);
                }
            }
        }
        io_uring_cq_advance(&ring, n);
    }

    printf("uring echo server exit: conns=%lu requests=%lu bytes=%lu\n",
           g_conns, g_requests, g_bytes);
    io_uring_queue_exit(&ring);
    close(lfd);
    return 0;
}
