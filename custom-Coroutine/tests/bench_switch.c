#define _GNU_SOURCE
#include "co.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

/*
 * 切换性能测试：ncoro 个协程各自 co_yield 若干次。
 * 一次 yield 包含：协程 swapcontext 回调度器 + 调度器 swapcontext 到下一个协程。
 * 用法：bench_switch [ncoro] [nyield_per_coro]
 */

static int g_nyield = 100000;
static long g_yields = 0;

static void ping(void *arg) {
    (void)arg;
    for (int i = 0; i < g_nyield; i++) {
        co_yield();
        g_yields++;
    }
}

static double now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1e6;
}

int main(int argc, char **argv) {
    int ncoro = argc > 1 ? atoi(argv[1]) : 100;
    g_nyield = argc > 2 ? atoi(argv[2]) : 100000;
    if (ncoro <= 0 || g_nyield <= 0) {
        fprintf(stderr, "usage: %s [ncoro] [nyield_per_coro]\n", argv[0]);
        return 1;
    }
    if (!co_schedule_create()) {
        perror("co_schedule_create");
        return 1;
    }
    for (int i = 0; i < ncoro; i++) {
        if (!co_create(ping, NULL)) {
            fprintf(stderr, "co_create failed at %d\n", i);
            return 1;
        }
    }
    double t0 = now_ms();
    co_schedule_run();
    double t1 = now_ms();

    double elapsed = t1 - t0;
    printf("coroutines=%d yields_per_coro=%d total_yields=%ld elapsed=%.1f ms "
           "ns_per_switch=%.0f\n",
           ncoro, g_nyield, g_yields, elapsed, elapsed * 1e6 / (double)g_yields);
    co_schedule_free(NULL);
    return 0;
}
