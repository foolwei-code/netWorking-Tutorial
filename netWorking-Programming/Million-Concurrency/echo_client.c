/*
 * echo_client.c — 百万并发压测用的客户端模拟器
 *
 * 做的事很简单：非阻塞 connect 一批连接（轮询分配到多个服务端端口），
 * 用 epoll 等它们全部连上，每 1000 个连接打印一次耗时；可选 --verify 发一句
 * "hello\n" 校验回显，然后保持连接 hold_sec 秒，最后用 SO_LINGER(0) 直接 RST
 * 关闭，避免测试结束后在客户端堆一片 TIME_WAIT。
 *
 * 编译: gcc -Wall -Wextra -Werror -O2 -o echo_client echo_client.c
 * 运行: ./echo_client [port_base=2048] [port_count=20] [conns=1000] [hold_sec=2] [--verify]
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

#define MAX_EVENTS 1024
#define REPORT_EVERY 1000

static double now_ms(void)
{
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (double)tv.tv_sec * 1000.0 + (double)tv.tv_usec / 1000.0;
}

static void raise_nofile(void)
{
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) < 0) return;
    if (rl.rlim_cur < rl.rlim_max) {
        rl.rlim_cur = rl.rlim_max;
        if (setrlimit(RLIMIT_NOFILE, &rl) == 0) {
            printf("nofile: raised soft limit to %llu\n", (unsigned long long)rl.rlim_cur);
        }
    }
}

int main(int argc, char *argv[])
{
    int port_base = 2048;
    int port_count = 20;
    int conns = 1000;
    int hold_sec = 2;
    int verify = 0;

    int pos = 0;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--verify") == 0) { verify = 1; continue; }
        int v = atoi(argv[i]);
        if (pos == 0) port_base = v;
        else if (pos == 1) port_count = v;
        else if (pos == 2) conns = v;
        else if (pos == 3) hold_sec = v;
        pos++;
    }
    if (port_base <= 0 || port_base > 65535 || port_count <= 0 ||
        port_base + port_count - 1 > 65535 || conns <= 0 || hold_sec < 0) {
        fprintf(stderr, "usage: %s [port_base] [port_count] [conns] [hold_sec] [--verify]\n", argv[0]);
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);
    raise_nofile();

    int epfd = epoll_create1(EPOLL_CLOEXEC);
    if (epfd < 0) { perror("epoll_create1"); return 1; }

    int *fds = malloc((size_t)conns * sizeof(int));
    unsigned char *state = calloc((size_t)conns, 1);
    /* state: 0=connecting 1=connected 2=failed 3=verified 4=verify failed */
    if (!fds || !state) { perror("malloc"); return 1; }
    for (int i = 0; i < conns; i++) fds[i] = -1;

    double t0 = now_ms();
    int connected = 0, failed = 0, done = 0, inflight = 0;
    int next_report = REPORT_EVERY;

    for (int i = 0; i < conns; i++) {
        int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (fd < 0) { failed++; done++; continue; }
        fds[i] = fd;

        struct sockaddr_in addr;
        memset(&addr, 0, sizeof(addr));
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons((uint16_t)(port_base + (i % port_count)));

        int r = connect(fd, (struct sockaddr *)&addr, sizeof(addr));
        if (r == 0) {
            state[i] = 1;
            connected++;
            done++;
        } else if (errno == EINPROGRESS) {
            state[i] = 0;
            struct epoll_event ev;
            memset(&ev, 0, sizeof(ev));
            ev.events = EPOLLOUT;
            ev.data.u32 = (uint32_t)i;
            if (epoll_ctl(epfd, EPOLL_CTL_ADD, fd, &ev) < 0) {
                perror("epoll_ctl ADD");
                close(fd);
                fds[i] = -1;
                state[i] = 2;
                failed++;
                done++;
            } else {
                inflight++;
            }
        } else {
            close(fd);
            fds[i] = -1;
            state[i] = 2;
            failed++;
            done++;
        }
    }

    struct epoll_event evs[MAX_EVENTS];
    while (done < conns) {
        int n = epoll_wait(epfd, evs, MAX_EVENTS, 10000);
        if (n < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }
        if (n == 0) {
            fprintf(stderr, "timeout: %d/%d still connecting\n", conns - done, conns);
            break;
        }
        for (int i = 0; i < n; i++) {
            uint32_t idx = evs[i].data.u32;
            if (state[idx] != 0) continue;
            int err = 0;
            socklen_t len = sizeof(err);
            if (getsockopt(fds[idx], SOL_SOCKET, SO_ERROR, &err, &len) < 0) err = errno;
            epoll_ctl(epfd, EPOLL_CTL_DEL, fds[idx], NULL);
            inflight--;
            if (err == 0) {
                state[idx] = 1;
                connected++;
            } else {
                close(fds[idx]);
                fds[idx] = -1;
                state[idx] = 2;
                failed++;
            }
            done++;
            if (done >= next_report) {
                double ms = now_ms() - t0;
                printf("progress: %d/%d, connected=%d failed=%d, elapsed=%.0f ms (%.2f ms / 1000)\n",
                       done, conns, connected, failed, ms, ms / (done / 1000.0));
                fflush(stdout);
                next_report += REPORT_EVERY;
            }
        }
    }
    double connect_ms = now_ms() - t0;
    printf("connect done: connected=%d failed=%d inflight=%d elapsed=%.0f ms (%.2f ms / 1000)\n",
           connected, failed, inflight, connect_ms,
           connected ? connect_ms / (connected / 1000.0) : 0.0);
    fflush(stdout);

    /* ---- 可选：回显校验 ---- */
    if (verify && connected > 0) {
        const char *msg = "hello\n";
        size_t mlen = strlen(msg);
        char *vbuf = calloc((size_t)conns, 8);
        unsigned char *vlen = calloc((size_t)conns, 1);
        if (!vbuf || !vlen) { perror("calloc"); return 1; }

        int sent = 0;
        for (int i = 0; i < conns; i++) {
            if (state[i] != 1) continue;
            ssize_t n = send(fds[i], msg, mlen, MSG_NOSIGNAL);
            if (n == (ssize_t)mlen) {
                sent++;
                struct epoll_event ev;
                memset(&ev, 0, sizeof(ev));
                ev.events = EPOLLIN;
                ev.data.u32 = (uint32_t)i;
                epoll_ctl(epfd, EPOLL_CTL_ADD, fds[i], &ev);
            } else {
                state[i] = 4;
            }
        }
        int verified = 0, vbad = 0;
        double v0 = now_ms();
        while (1) {
            int pending = 0;
            for (int i = 0; i < conns; i++) if (state[i] == 1) pending++;
            if (pending == 0 || now_ms() - v0 > 10000.0) break;
            int n = epoll_wait(epfd, evs, MAX_EVENTS, 200);
            if (n <= 0) continue;
            for (int i = 0; i < n; i++) {
                uint32_t idx = evs[i].data.u32;
                if (state[idx] != 1) continue;
                ssize_t r = recv(fds[idx], vbuf + (size_t)idx * 8 + vlen[idx],
                                 (size_t)(8 - vlen[idx]), 0);
                if (r > 0) {
                    vlen[idx] += (unsigned char)r;
                    if (vlen[idx] >= mlen) {
                        epoll_ctl(epfd, EPOLL_CTL_DEL, fds[idx], NULL);
                        if (memcmp(vbuf + (size_t)idx * 8, msg, mlen) == 0) {
                            state[idx] = 3;
                            verified++;
                        } else {
                            state[idx] = 4;
                            vbad++;
                        }
                    }
                } else if (r == 0 || (r < 0 && errno != EAGAIN && errno != EINTR)) {
                    epoll_ctl(epfd, EPOLL_CTL_DEL, fds[idx], NULL);
                    state[idx] = 4;
                    vbad++;
                }
            }
        }
        int timeout = 0;
        for (int i = 0; i < conns; i++) if (state[i] == 1) timeout++;
        printf("verify: sent=%d verified=%d mismatch_or_error=%d timeout=%d\n",
               sent, verified, vbad, timeout);
        fflush(stdout);
        free(vbuf);
        free(vlen);
    }

    /* ---- 保持连接 ---- */
    if (hold_sec > 0) {
        printf("holding %d connections for %d s ...\n", connected, hold_sec);
        fflush(stdout);
        for (int s = 0; s < hold_sec; s++) sleep(1);
    }

    /* ---- 清理：SO_LINGER(0) 直接 RST，不在客户端留 TIME_WAIT ---- */
    struct linger lg;
    lg.l_onoff = 1;
    lg.l_linger = 0;
    for (int i = 0; i < conns; i++) {
        if (fds[i] >= 0) {
            setsockopt(fds[i], SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
            close(fds[i]);
        }
    }
    printf("closed %d sockets (RST)\n", connected + failed);
    free(fds);
    free(state);
    close(epfd);
    return 0;
}
