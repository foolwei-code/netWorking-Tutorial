#define _GNU_SOURCE
#include "co.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

/*
 * 基于 hook 的协程 echo 客户端：
 * 一次性创建 conns 个协程，每个协程用同步写法 connect/send/recv/close，
 * 全部并发执行。用法：echo_client <ip> <port> <conns> [hold_ms]
 */

typedef struct {
    const char *ip;
    int port;
    int idx;
    int hold_ms;
} client_arg_t;

static long g_ok = 0;
static long g_fail = 0;
static long g_bytes = 0;

static void client_entry(void *arg) {
    client_arg_t *a = (client_arg_t *)arg;

    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        g_fail++;
        return;
    }

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)a->port);
    if (inet_pton(AF_INET, a->ip, &addr.sin_addr) != 1) {
        g_fail++;
        close(fd);
        return;
    }
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        g_fail++;
        close(fd);
        return;
    }

    char msg[64];
    int len = snprintf(msg, sizeof(msg), "hello coroutine #%d", a->idx);
    ssize_t off = 0;
    while (off < len) {
        ssize_t w = send(fd, msg + off, (size_t)(len - off), 0);
        if (w <= 0) {
            g_fail++;
            close(fd);
            return;
        }
        off += w;
    }

    char buf[64];
    int got = 0;
    while (got < len) {
        ssize_t n = recv(fd, buf + got, (size_t)(len - got), 0);
        if (n <= 0) {
            g_fail++;
            close(fd);
            return;
        }
        got += (int)n;
    }
    if (got != len || memcmp(buf, msg, (size_t)len) != 0) {
        g_fail++;
        close(fd);
        return;
    }
    g_bytes += len;

    if (a->hold_ms > 0) {
        co_sleep(a->hold_ms);
    }
    close(fd);
    g_ok++;
}

int main(int argc, char **argv) {
    if (argc < 4) {
        fprintf(stderr, "usage: %s <ip> <port> <conns> [hold_ms]\n", argv[0]);
        return 1;
    }
    const char *ip = argv[1];
    int port = atoi(argv[2]);
    int conns = atoi(argv[3]);
    int hold_ms = argc > 4 ? atoi(argv[4]) : 0;
    if (conns <= 0) {
        fprintf(stderr, "conns must be > 0\n");
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);
    if (co_hook_init() < 0) {
        perror("co_hook_init");
        return 1;
    }
    if (!co_schedule_create()) {
        perror("co_schedule_create");
        return 1;
    }

    client_arg_t *args = (client_arg_t *)calloc((size_t)conns, sizeof(*args));
    if (!args) {
        perror("calloc");
        return 1;
    }

    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);

    int created = 0;
    for (int i = 0; i < conns; i++) {
        args[i].ip = ip;
        args[i].port = port;
        args[i].idx = i;
        args[i].hold_ms = hold_ms;
        if (!co_create(client_entry, &args[i])) {
            fprintf(stderr, "co_create failed at %d\n", i);
            break;
        }
        created++;
    }

    co_schedule_run();
    clock_gettime(CLOCK_MONOTONIC, &t1);

    double ms = (double)(t1.tv_sec - t0.tv_sec) * 1000.0 +
                (double)(t1.tv_nsec - t0.tv_nsec) / 1e6;
    printf("conns=%d ok=%ld fail=%ld bytes=%ld elapsed=%.1f ms\n", created, g_ok, g_fail,
           g_bytes, ms);

    co_schedule_free(NULL);
    free(args);
    return g_fail ? 1 : 0;
}
