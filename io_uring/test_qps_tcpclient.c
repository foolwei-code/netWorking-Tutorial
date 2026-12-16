/*
 * test_qps_tcpclient.c —— 多线程 TCP 压测客户端（对应课程里的测试工具）
 *
 * 用法：
 *   ./test_qps_tcpclient -s 127.0.0.1 -p 2048 -t 50 -c 100 -n 1000000 -b 64 -m long
 *
 * 参数：
 *   -s  服务器 IP（默认 127.0.0.1）
 *   -p  端口（默认 2048）
 *   -t  线程数（默认 1）
 *   -c  每个线程的连接数（默认 1；总连接数 = t * c）
 *   -n  总请求数（默认 10000；平均分给各线程，余数给前面的线程）
 *   -b  每个请求的字节数（默认 64）
 *   -m  long：长连接，每个请求 = send + recv + 校验（默认）
 *       short：短连接，每个请求 = connect + send + recv + 校验 + close
 *
 * 每个线程内对 c 个连接轮询发请求；线程结束后汇总各自的成功/失败计数，
 * 不共享计数器、不加锁（与课程里"失败数可近似"的做法相比，这里直接做到精确）。
 *
 * 编译：gcc -O2 -Wall -Wextra -Werror -D_GNU_SOURCE test_qps_tcpclient.c -lpthread -o test_qps_tcpclient
 */
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

typedef struct test_context {
    char serverip[32];
    int port;
    int threadnum;
    int connection; /* 每个线程的连接数 */
    long request;   /* 总请求数 */
    int pkt_size;   /* 请求包大小 */
    int short_conn; /* 1 = 短连接模式 */
} test_context_t;

typedef struct thread_arg {
    const test_context_t *ctx;
    int tid;
    long ok;
    long fail;
} thread_arg_t;

static int connect_tcpserver(const char *ip, int port)
{
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) != 1) {
        close(fd);
        return -1;
    }
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(fd);
        return -1;
    }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    return fd;
}

static int send_all(int fd, const char *buf, size_t len)
{
    size_t off = 0;
    while (off < len) {
        ssize_t n = send(fd, buf + off, len - off, 0);
        if (n > 0) {
            off += (size_t)n;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            return -1;
        }
    }
    return 0;
}

static int recv_all(int fd, char *buf, size_t len)
{
    size_t off = 0;
    while (off < len) {
        ssize_t n = recv(fd, buf + off, len - off, 0);
        if (n > 0) {
            off += (size_t)n;
        } else if (n < 0 && errno == EINTR) {
            continue;
        } else {
            return -1;
        }
    }
    return 0;
}

/* 一个请求：发 pkt_size 字节，收 pkt_size 字节，逐字节校验 */
static int one_request(int fd, const char *wbuf, char *rbuf, size_t len)
{
    if (send_all(fd, wbuf, len) < 0) return -1;
    if (recv_all(fd, rbuf, len) < 0) return -1;
    if (memcmp(wbuf, rbuf, len) != 0) return -1;
    return 0;
}

static void *worker(void *arg)
{
    thread_arg_t *ta = (thread_arg_t *)arg;
    const test_context_t *ctx = ta->ctx;
    size_t pkt = (size_t)ctx->pkt_size;

    char *wbuf = malloc(pkt);
    char *rbuf = malloc(pkt);
    if (!wbuf || !rbuf) {
        ta->fail = 1;
        free(wbuf);
        free(rbuf);
        return NULL;
    }
    for (size_t i = 0; i < pkt; i++) {
        wbuf[i] = (char)('A' + (int)(i % 26));
    }

    /* 请求数均分：前 rem 个线程各多拿 1 个 */
    long base = ctx->request / ctx->threadnum;
    long rem = ctx->request % ctx->threadnum;
    long my_req = base + (ta->tid < rem ? 1 : 0);

    if (ctx->short_conn) {
        for (long i = 0; i < my_req; i++) {
            int fd = connect_tcpserver(ctx->serverip, ctx->port);
            if (fd < 0) {
                ta->fail++;
                continue;
            }
            if (one_request(fd, wbuf, rbuf, pkt) == 0) {
                ta->ok++;
            } else {
                ta->fail++;
            }
            close(fd);
        }
    } else {
        int nconn = ctx->connection;
        int *fds = malloc(sizeof(int) * (size_t)nconn);
        if (!fds) {
            ta->fail = my_req;
            free(wbuf);
            free(rbuf);
            return NULL;
        }
        int alive = 0;
        for (int i = 0; i < nconn; i++) {
            fds[i] = connect_tcpserver(ctx->serverip, ctx->port);
            if (fds[i] >= 0) {
                alive++;
            } else {
                ta->fail++;
            }
        }
        if (alive > 0) {
            for (long i = 0; i < my_req; i++) {
                /* 从上次用过的下一个连接开始找，避免总挑到失败的那个 */
                int fd = -1;
                for (int k = 0; k < nconn; k++) {
                    int idx = (int)((i + k) % nconn);
                    if (fds[idx] >= 0) {
                        fd = fds[idx];
                        break;
                    }
                }
                if (fd < 0) {
                    ta->fail++;
                    continue;
                }
                if (one_request(fd, wbuf, rbuf, pkt) == 0) {
                    ta->ok++;
                } else {
                    ta->fail++;
                }
            }
        } else {
            ta->fail += my_req;
        }
        for (int i = 0; i < nconn; i++) {
            if (fds[i] >= 0) close(fds[i]);
        }
        free(fds);
    }

    free(wbuf);
    free(rbuf);
    return NULL;
}

static void usage(const char *prog)
{
    fprintf(stderr,
            "usage: %s [-s ip] [-p port] [-t threads] [-c conns_per_thread] "
            "[-n requests] [-b pkt_size] [-m long|short]\n",
            prog);
}

int main(int argc, char **argv)
{
    test_context_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    snprintf(ctx.serverip, sizeof(ctx.serverip), "127.0.0.1");
    ctx.port = 2048;
    ctx.threadnum = 1;
    ctx.connection = 1;
    ctx.request = 10000;
    ctx.pkt_size = 64;

    int opt;
    while ((opt = getopt(argc, argv, "s:p:t:c:n:b:m:h")) != -1) {
        switch (opt) {
        case 's':
            snprintf(ctx.serverip, sizeof(ctx.serverip), "%s", optarg);
            break;
        case 'p':
            ctx.port = atoi(optarg);
            break;
        case 't':
            ctx.threadnum = atoi(optarg);
            break;
        case 'c':
            ctx.connection = atoi(optarg);
            break;
        case 'n':
            ctx.request = atol(optarg);
            break;
        case 'b':
            ctx.pkt_size = atoi(optarg);
            break;
        case 'm':
            if (strcmp(optarg, "short") == 0) {
                ctx.short_conn = 1;
            } else if (strcmp(optarg, "long") == 0) {
                ctx.short_conn = 0;
            } else {
                usage(argv[0]);
                return 1;
            }
            break;
        case 'h':
        default:
            usage(argv[0]);
            return opt == 'h' ? 0 : 1;
        }
    }

    if (ctx.threadnum <= 0 || ctx.connection <= 0 || ctx.request <= 0 ||
        ctx.pkt_size <= 0 || ctx.pkt_size > 4096) {
        fprintf(stderr, "invalid argument\n");
        usage(argv[0]);
        return 1;
    }

    printf("[config] server=%s:%d threads=%d conns/thread=%d total_conns=%d "
           "requests=%ld pkt=%dB mode=%s\n",
           ctx.serverip, ctx.port, ctx.threadnum, ctx.connection,
           ctx.threadnum * ctx.connection, ctx.request, ctx.pkt_size,
           ctx.short_conn ? "short" : "long");
    fflush(stdout);

    pthread_t *ptid = malloc(sizeof(pthread_t) * (size_t)ctx.threadnum);
    thread_arg_t *args = calloc((size_t)ctx.threadnum, sizeof(thread_arg_t));
    if (!ptid || !args) {
        fprintf(stderr, "malloc failed\n");
        free(ptid);
        free(args);
        return 1;
    }

    struct timeval begin, end;
    gettimeofday(&begin, NULL);

    int created = 0;
    for (int i = 0; i < ctx.threadnum; i++) {
        args[i].ctx = &ctx;
        args[i].tid = i;
        if (pthread_create(&ptid[i], NULL, worker, &args[i]) != 0) {
            fprintf(stderr, "pthread_create %d failed\n", i);
            break;
        }
        created++;
    }

    long ok = 0, fail = 0;
    for (int i = 0; i < created; i++) {
        pthread_join(ptid[i], NULL);
        ok += args[i].ok;
        fail += args[i].fail;
    }
    /* 没创建成功的线程对应的请求全部记失败 */
    for (int i = created; i < ctx.threadnum; i++) {
        long base = ctx.request / ctx.threadnum;
        long rem = ctx.request % ctx.threadnum;
        fail += base + (i < rem ? 1 : 0);
    }

    gettimeofday(&end, NULL);
    double elapsed_ms = (end.tv_sec - begin.tv_sec) * 1000.0 +
                        (end.tv_usec - begin.tv_usec) / 1000.0;
    double qps = elapsed_ms > 0 ? (double)ok / (elapsed_ms / 1000.0) : 0;

    printf("[result] ok=%ld fail=%ld elapsed=%.1f ms QPS=%.0f\n", ok, fail, elapsed_ms, qps);

    free(ptid);
    free(args);
    return fail == 0 ? 0 : 1;
}
