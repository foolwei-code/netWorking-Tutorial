#define _GNU_SOURCE
#include "co.h"

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

/*
 * 演示协程切换原语与定时器：
 *   coro A: 打印 A1 -> yield -> A2 -> yield -> A3
 *   coro B: 打印 B1 -> yield -> B2
 *   main:   co_resume(A) / co_resume(B) 交替驱动，观察输出顺序
 * 然后创建 3 个不同休眠时长的协程，验证调度器按到期时间排序唤醒。
 */

static void log_line(const char *s) {
    printf("%s\n", s);
    fflush(stdout);
}

static void coro_a(void *arg) {
    (void)arg;
    log_line("A1");
    co_yield();
    log_line("A2");
    co_yield();
    log_line("A3");
}

static void coro_b(void *arg) {
    (void)arg;
    log_line("B1");
    co_yield();
    log_line("B2");
}

static double now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1e6;
}

static double g_t0;

static void sleeper(void *arg) {
    int ms = (int)(intptr_t)arg;
    co_sleep(ms);
    printf("sleeper %d ms woke at %.0f ms\n", ms, now_ms() - g_t0);
    fflush(stdout);
}

int main(void) {
    if (!co_schedule_create()) {
        perror("co_schedule_create");
        return 1;
    }

    printf("== manual resume/yield ==\n");
    co_t *a = co_create(coro_a, NULL);
    co_t *b = co_create(coro_b, NULL);
    co_resume(a);
    co_resume(b);
    co_resume(a);
    co_resume(b);
    co_resume(a);

    printf("== timer order ==\n");
    g_t0 = now_ms();
    co_create(sleeper, (void *)(intptr_t)300);
    co_create(sleeper, (void *)(intptr_t)100);
    co_create(sleeper, (void *)(intptr_t)200);
    co_schedule_run();

    co_schedule_free(NULL);
    return 0;
}
