#define _GNU_SOURCE
#include "co.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/*
 * 基于 hook 的协程 echo 服务器：
 *  - acceptor 协程负责 accept，每来一个连接就 co_create 一个 client 协程；
 *  - client 协程里用普通的 recv/send 写同步代码，阻塞时由 hook 自动让出；
 *  - stats 协程每秒 co_sleep 一次打印统计。
 */

static long g_active = 0;
static long g_total = 0;
static long g_bytes = 0;

static void client_entry(void *arg) {
    int cfd = (int)(intptr_t)arg;
    char buf[4096];

    for (;;) {
        ssize_t n = recv(cfd, buf, sizeof(buf), 0);
        if (n <= 0) {
            break;
        }
        ssize_t off = 0;
        while (off < n) {
            ssize_t w = send(cfd, buf + off, (size_t)(n - off), 0);
            if (w <= 0) {
                goto out;
            }
            off += w;
        }
        g_bytes += n;
    }
out:
    close(cfd);
    g_active--;
}

static void stats_entry(void *arg) {
    (void)arg;
    for (;;) {
        co_sleep(1000);
        printf("[stats] active=%ld total=%ld bytes=%ld\n", g_active, g_total, g_bytes);
        fflush(stdout);
    }
}

static void acceptor_entry(void *arg) {
    int lfd = (int)(intptr_t)arg;
    int one = 1;

    for (;;) {
        int cfd = accept(lfd, NULL, NULL);
        if (cfd < 0) {
            if (errno == EINTR) {
                continue;
            }
            perror("accept");
            break;
        }
        setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        g_active++;
        g_total++;
        if (!co_create(client_entry, (void *)(intptr_t)cfd)) {
            close(cfd);
            g_active--;
        }
    }
}

int main(int argc, char **argv) {
    int port = argc > 1 ? atoi(argv[1]) : 8888;

    signal(SIGPIPE, SIG_IGN);
    if (co_hook_init() < 0) {
        perror("co_hook_init");
        return 1;
    }
    if (!co_schedule_create()) {
        perror("co_schedule_create");
        return 1;
    }

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    if (lfd < 0) {
        perror("socket");
        return 1;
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
        return 1;
    }
    if (listen(lfd, 4096) < 0) {
        perror("listen");
        return 1;
    }
    printf("coroutine echo server listening on 0.0.0.0:%d\n", port);
    fflush(stdout);

    co_create(acceptor_entry, (void *)(intptr_t)lfd);
    co_create(stats_entry, NULL);
    co_schedule_run();
    return 0;
}
