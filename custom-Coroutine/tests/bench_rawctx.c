#define _GNU_SOURCE
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <ucontext.h>

/*
 * 裸 swapcontext 基准：两个上下文来回切换，测量单次 swapcontext 的耗时，
 * 用于对比协程库的 yield 开销（调度器 + 入队/出队 + 两次 swapcontext）。
 * 用法：bench_rawctx [pairs]
 */

#define STACK_SIZE (64 * 1024)

static ucontext_t g_main_ctx;
static ucontext_t g_other_ctx;
static int g_pairs = 2000000;

static double now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1e6;
}

static void other_entry(void) {
    for (int i = 0; i < g_pairs; i++) {
        swapcontext(&g_other_ctx, &g_main_ctx);
    }
}

int main(int argc, char **argv) {
    if (argc > 1) {
        g_pairs = atoi(argv[1]);
    }
    if (g_pairs <= 0) {
        fprintf(stderr, "usage: %s [pairs]\n", argv[0]);
        return 1;
    }
    char *stack = (char *)malloc(STACK_SIZE);
    if (!stack) {
        perror("malloc");
        return 1;
    }
    if (getcontext(&g_other_ctx) < 0) {
        perror("getcontext");
        return 1;
    }
    g_other_ctx.uc_stack.ss_sp = stack;
    g_other_ctx.uc_stack.ss_size = STACK_SIZE;
    g_other_ctx.uc_link = &g_main_ctx;
    makecontext(&g_other_ctx, other_entry, 0);

    double t0 = now_ms();
    for (int i = 0; i < g_pairs; i++) {
        swapcontext(&g_main_ctx, &g_other_ctx);
    }
    double t1 = now_ms();

    printf("raw_swapcontext pairs=%d elapsed=%.1f ms ns_per_swapcontext=%.0f\n", g_pairs,
           t1 - t0, (t1 - t0) * 1e6 / (2.0 * g_pairs));
    free(stack);
    return 0;
}
