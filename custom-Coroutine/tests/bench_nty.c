#include "nty_coroutine.h"
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

static int g_nyield = 1000000;
static long g_yields = 0;

static void ping(void *arg) {
    (void)arg;
    for (int i = 0; i < g_nyield; i++) {
        /* nty_coroutine_sleep(0) = 重新入 ready 队列 + yield，与 co_yield 语义一致 */
        nty_coroutine_sleep(0);
        g_yields++;
    }
}

int main(int argc, char **argv) {
    int ncoro = argc > 1 ? atoi(argv[1]) : 2;
    g_nyield = argc > 2 ? atoi(argv[2]) : 1000000;
    /* NtyCo 的 nty_schedule_create 没有 return 语句，不能检查返回值 */
    extern int nty_schedule_create(int stack_size);
    nty_schedule_create(0);
    for (int i = 0; i < ncoro; i++) {
        nty_coroutine *co = NULL;
        if (nty_coroutine_create(&co, ping, NULL) != 0) {
            fprintf(stderr, "nty_coroutine_create failed\n");
            return 1;
        }
    }
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    nty_schedule_run();
    clock_gettime(CLOCK_MONOTONIC, &t1);
    double ms = (double)(t1.tv_sec - t0.tv_sec) * 1000.0 + (double)(t1.tv_nsec - t0.tv_nsec) / 1e6;
    printf("ntyco(ncoro=%d yields=%ld) elapsed=%.1f ms ns_per_switch=%.0f\n", ncoro, g_yields, ms, ms * 1e6 / g_yields);
    return 0;
}
