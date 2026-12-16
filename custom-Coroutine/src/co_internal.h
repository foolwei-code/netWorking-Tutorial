#ifndef CO_INTERNAL_H
#define CO_INTERNAL_H

#include "co.h"

#include <stddef.h>
#include <stdint.h>
#include <ucontext.h>

typedef enum {
    CO_STATUS_READY = 0,
    CO_STATUS_RUNNING,
    CO_STATUS_SLEEP,
    CO_STATUS_WAIT,
    CO_STATUS_EXITED,
} co_status_t;

struct co {
    /* 每个协程独立的 ucontext 与栈：swapcontext 直接切换，无需拷贝栈 */
    ucontext_t ctx;
    void *stack;
    size_t stack_size;

    co_func_t func;
    void *arg;

    co_status_t status;
    co_schedule_t *sched;
    int id;

    /* ready 队列（侵入式双向链表） */
    struct co *rprev;
    struct co *rnext;
    int in_ready;

    /* sleep 最小堆 */
    uint64_t sleep_until; /* 绝对时间，us */
    int heap_idx;         /* 不在堆中为 -1 */

    /* wait 表（按 fd 索引） */
    int wait_fd; /* 不在等待为 -1 */
    uint32_t wait_events;
    uint32_t revents;
};

struct co_schedule {
    ucontext_t main_ctx; /* 调度器上下文，也是所有协程 uc_link 的目标 */
    co_t *current;       /* 当前正在运行的协程 */

    co_t *ready_head;
    co_t *ready_tail;

    co_t **sleep_heap; /* 按 sleep_until 的最小堆 */
    int sleep_n;
    int sleep_cap;

    co_t **wait_table; /* wait_table[fd] = 等待该 fd 的协程 */
    int wait_cap;
    int nwait;

    int epoll_fd;
    int event_fd; /* eventfd，用于打断 epoll_wait */

    int nco;     /* 存活协程数 */
    int next_id; /* 自增 id */
    int running;
    int spin; /* ready 非空时，连续多少批没有 poll */
};

/* schedule.c */
uint64_t co_now_us(void);
void co_ready_push(co_schedule_t *s, co_t *co);
void co_ready_remove(co_schedule_t *s, co_t *co);
co_t *co_ready_pop(co_schedule_t *s);
void co_heap_push(co_schedule_t *s, co_t *co);
void co_heap_remove(co_schedule_t *s, co_t *co);
int co_wait_add(co_schedule_t *s, int fd, co_t *co, uint32_t events);
void co_wait_remove(co_schedule_t *s, int fd);
void co_wake_fd(co_schedule_t *s, int fd, uint32_t events);

/* co.c */
void co_destroy(co_schedule_t *s, co_t *co);

#endif /* CO_INTERNAL_H */
