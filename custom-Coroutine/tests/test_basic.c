#define _GNU_SOURCE
#include "co.h"

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <time.h>
#include <unistd.h>

static int g_fail = 0;

#define CHECK(cond)                                                          \
    do {                                                                     \
        if (!(cond)) {                                                       \
            fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); \
            g_fail++;                                                        \
        }                                                                    \
    } while (0)

static double now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1e6;
}

static char g_buf[512];
static int g_len = 0;

static void seq_reset(void) {
    g_len = 0;
    g_buf[0] = '\0';
}

static void seq_add(const char *s) {
    while (*s && g_len < (int)sizeof(g_buf) - 1) {
        g_buf[g_len++] = *s++;
    }
    g_buf[g_len] = '\0';
}

/* ---------- 1. 原语：resume / yield ---------- */
static void seq_a(void *arg) {
    (void)arg;
    seq_add("A1 ");
    co_yield();
    seq_add("A2 ");
    co_yield();
    seq_add("A3 ");
}

static void seq_b(void *arg) {
    (void)arg;
    seq_add("B1 ");
    co_yield();
    seq_add("B2 ");
}

static void test_resume_yield(void) {
    seq_reset();
    co_t *a = co_create(seq_a, NULL);
    co_t *b = co_create(seq_b, NULL);
    CHECK(a != NULL && b != NULL);

    co_resume(a);
    CHECK(strcmp(g_buf, "A1 ") == 0);
    co_resume(b);
    CHECK(strcmp(g_buf, "A1 B1 ") == 0);
    co_resume(a);
    CHECK(strcmp(g_buf, "A1 B1 A2 ") == 0);
    co_resume(b);
    CHECK(strcmp(g_buf, "A1 B1 A2 B2 ") == 0);
    co_resume(a);
    CHECK(strcmp(g_buf, "A1 B1 A2 B2 A3 ") == 0);
    printf("test_resume_yield: %s\n", g_fail ? "FAIL" : "ok");
}

/* ---------- 2. 调度器 FIFO 轮转 ---------- */
static void worker(void *arg) {
    int id = (int)(intptr_t)arg;
    for (int i = 0; i < 3; i++) {
        char tmp[8];
        snprintf(tmp, sizeof(tmp), "%d%d ", id, i);
        seq_add(tmp);
        co_yield();
    }
}

static void test_scheduler_round_robin(void) {
    seq_reset();
    for (int i = 0; i < 3; i++) {
        CHECK(co_create(worker, (void *)(intptr_t)i) != NULL);
    }
    CHECK(co_schedule_run() == 0);
    CHECK(strcmp(g_buf, "00 10 20 01 11 21 02 12 22 ") == 0);
    printf("test_scheduler_round_robin: %s\n", g_fail ? "FAIL" : "ok");
}

/* ---------- 3. sleep 定时顺序 ---------- */
static void sleeper(void *arg) {
    int id = (int)(intptr_t)arg;
    int ms = id == 0 ? 300 : (id == 1 ? 100 : 200);
    co_sleep(ms);
    char tmp[8];
    snprintf(tmp, sizeof(tmp), "%d ", id);
    seq_add(tmp);
}

static void test_sleep_order(void) {
    seq_reset();
    double t0 = now_ms();
    CHECK(co_create(sleeper, (void *)(intptr_t)0) != NULL);
    CHECK(co_create(sleeper, (void *)(intptr_t)1) != NULL);
    CHECK(co_create(sleeper, (void *)(intptr_t)2) != NULL);
    CHECK(co_schedule_run() == 0);
    double elapsed = now_ms() - t0;
    CHECK(strcmp(g_buf, "1 2 0 ") == 0);
    CHECK(elapsed >= 280.0 && elapsed < 800.0);
    printf("test_sleep_order: %s (elapsed %.0f ms, order=%s)\n", g_fail ? "FAIL" : "ok",
           elapsed, g_buf);
}

/* ---------- 4. 嵌套函数里 yield ---------- */
static void helper_yield(void) {
    co_yield();
}

static void nested(void *arg) {
    (void)arg;
    seq_add("n1 ");
    helper_yield();
    seq_add("n2 ");
}

static void test_nested_yield(void) {
    seq_reset();
    co_t *c = co_create(nested, NULL);
    CHECK(c != NULL);
    co_resume(c);
    CHECK(strcmp(g_buf, "n1 ") == 0);
    co_resume(c);
    CHECK(strcmp(g_buf, "n1 n2 ") == 0);
    printf("test_nested_yield: %s\n", g_fail ? "FAIL" : "ok");
}

/* ---------- 5. 大量协程 ---------- */
static long g_counter = 0;

static void counter_co(void *arg) {
    (void)arg;
    for (int i = 0; i < 100; i++) {
        g_counter++;
        co_yield();
    }
}

static void test_many_coroutines(void) {
    g_counter = 0;
    for (int i = 0; i < 1000; i++) {
        CHECK(co_create(counter_co, NULL) != NULL);
    }
    CHECK(co_schedule_run() == 0);
    CHECK(g_counter == 100000);
    printf("test_many_coroutines: %s (counter=%ld)\n", g_fail ? "FAIL" : "ok", g_counter);
}

/* ---------- 6. co_poll 超时 ---------- */
static int g_pipe[2];
static int g_poll_ret = -2;
static double g_poll_ms = 0;

static void poll_timeout_co(void *arg) {
    (void)arg;
    double t0 = now_ms();
    g_poll_ret = co_poll(g_pipe[0], EPOLLIN, 60);
    g_poll_ms = now_ms() - t0;
}

static void test_poll_timeout(void) {
    CHECK(pipe(g_pipe) == 0);
    g_poll_ret = -2;
    g_poll_ms = 0;
    CHECK(co_create(poll_timeout_co, NULL) != NULL);
    CHECK(co_schedule_run() == 0);
    CHECK(g_poll_ret == 0);
    CHECK(g_poll_ms >= 50.0 && g_poll_ms < 500.0);
    printf("test_poll_timeout: %s (ret=%d elapsed=%.0f ms)\n", g_fail ? "FAIL" : "ok",
           g_poll_ret, g_poll_ms);
    close(g_pipe[0]);
    close(g_pipe[1]);
}

/* ---------- 7. co_poll 被 IO 事件唤醒 ---------- */
static int g_wake_ret = -2;
static double g_wake_ms = 0;

static void poll_wait_co(void *arg) {
    (void)arg;
    double t0 = now_ms();
    g_wake_ret = co_poll(g_pipe[0], EPOLLIN, 1000);
    g_wake_ms = now_ms() - t0;
}

static void poll_writer_co(void *arg) {
    (void)arg;
    co_sleep(30);
    CHECK(write(g_pipe[1], "x", 1) == 1);
}

static void test_poll_wakeup(void) {
    CHECK(pipe(g_pipe) == 0);
    g_wake_ret = -2;
    g_wake_ms = 0;
    CHECK(co_create(poll_wait_co, NULL) != NULL);
    CHECK(co_create(poll_writer_co, NULL) != NULL);
    CHECK(co_schedule_run() == 0);
    CHECK((g_wake_ret & EPOLLIN) != 0);
    CHECK(g_wake_ms >= 20.0 && g_wake_ms < 500.0);
    char ch = 0;
    CHECK(read(g_pipe[0], &ch, 1) == 1 && ch == 'x');
    printf("test_poll_wakeup: %s (ret=%d elapsed=%.0f ms)\n", g_fail ? "FAIL" : "ok",
           g_wake_ret, g_wake_ms);
    close(g_pipe[0]);
    close(g_pipe[1]);
}

/* ---------- 8. 两个调度器（两个线程）互不干扰 ---------- */
#include <pthread.h>

static long g_thread_done = 0;

static void thread_co(void *arg) {
    int id = (int)(intptr_t)arg;
    co_sleep(10 * (id + 1));
    __sync_fetch_and_add(&g_thread_done, 1);
}

static void *thread_main(void *arg) {
    int id = (int)(intptr_t)arg;
    if (!co_schedule_create()) {
        return NULL;
    }
    if (!co_create(thread_co, (void *)(intptr_t)0) ||
        !co_create(thread_co, (void *)(intptr_t)1)) {
        return NULL;
    }
    co_schedule_run();
    co_schedule_free(NULL);
    return (void *)(intptr_t)(id + 1);
}

static void test_multi_scheduler(void) {
    pthread_t th[2];
    void *ret[2] = {NULL, NULL};
    g_thread_done = 0;
    for (int i = 0; i < 2; i++) {
        CHECK(pthread_create(&th[i], NULL, thread_main, (void *)(intptr_t)i) == 0);
    }
    for (int i = 0; i < 2; i++) {
        CHECK(pthread_join(th[i], &ret[i]) == 0);
        CHECK((intptr_t)ret[i] == i + 1);
    }
    CHECK(g_thread_done == 4);
    printf("test_multi_scheduler: %s\n", g_fail ? "FAIL" : "ok");
}

int main(void) {
    if (!co_schedule_create()) {
        perror("co_schedule_create");
        return 1;
    }
    test_resume_yield();
    test_scheduler_round_robin();
    test_sleep_order();
    test_nested_yield();
    test_many_coroutines();
    test_poll_timeout();
    test_poll_wakeup();
    test_multi_scheduler();

    co_schedule_free(NULL);
    if (g_fail) {
        printf("RESULT: %d FAILED\n", g_fail);
        return 1;
    }
    printf("RESULT: ALL PASSED\n");
    return 0;
}
