#define _GNU_SOURCE
#include "co.h"

#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <time.h>

/*
 * 创建/销毁与内存占用测试：创建 n 个空协程，记录创建耗时、运行耗时、峰值 RSS。
 * 用法：bench_create [n] [stack_kb]
 */

static void empty_co(void *arg) {
    (void)arg;
}

static double now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1e6;
}

static long rss_kb(void) {
    struct rusage ru;
    getrusage(RUSAGE_SELF, &ru);
    return ru.ru_maxrss;
}

int main(int argc, char **argv) {
    int n = argc > 1 ? atoi(argv[1]) : 100000;
    int stack_kb = argc > 2 ? atoi(argv[2]) : 64;
    if (n <= 0 || stack_kb <= 0) {
        fprintf(stderr, "usage: %s [n] [stack_kb]\n", argv[0]);
        return 1;
    }
    if (!co_schedule_create()) {
        perror("co_schedule_create");
        return 1;
    }

    double t0 = now_ms();
    for (int i = 0; i < n; i++) {
        if (!co_create_ex(empty_co, NULL, (size_t)stack_kb * 1024u)) {
            fprintf(stderr, "co_create_ex failed at %d\n", i);
            return 1;
        }
    }
    double t1 = now_ms();
    long rss_create = rss_kb();

    co_schedule_run();
    double t2 = now_ms();
    long rss_run = rss_kb();

    printf("n=%d stack=%d KB create=%.1f ms (%.0f ns/coro) run=%.1f ms "
           "rss_after_create=%ld MB rss_after_run=%ld MB\n",
           n, stack_kb, t1 - t0, (t1 - t0) * 1e6 / n, t2 - t1, rss_create / 1024,
           rss_run / 1024);
    co_schedule_free(NULL);
    return 0;
}
