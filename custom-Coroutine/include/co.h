#ifndef CO_H
#define CO_H

#include <stddef.h>
#include <stdint.h>
#include <sys/epoll.h>
#include <sys/types.h>

#ifdef __cplusplus
extern "C" {
#endif

#define CO_DEFAULT_STACK_SIZE (64 * 1024)
#define CO_MIN_STACK_SIZE     (16 * 1024)

typedef struct co_schedule co_schedule_t;
typedef struct co co_t;
typedef void (*co_func_t)(void *arg);

/* ---------------- scheduler ---------------- */
/* 创建并绑定到当前线程的调度器；若当前线程已有则直接返回 */
co_schedule_t *co_schedule_create(void);
/* 获取当前线程的调度器，没有则返回 NULL */
co_schedule_t *co_schedule_get(void);
/* 运行调度器，直到所有协程退出 */
int co_schedule_run(void);
/* 唤醒阻塞在 epoll_wait 上的调度器（可跨线程/信号处理函数调用） */
void co_schedule_wakeup(co_schedule_t *s);
/* 释放调度器（必须在没有运行协程时调用） */
void co_schedule_free(co_schedule_t *s);

/* ---------------- coroutine ---------------- */
/* 创建一个协程，默认栈大小 CO_DEFAULT_STACK_SIZE，创建后即进入 ready 队列 */
co_t *co_create(co_func_t func, void *arg);
co_t *co_create_ex(co_func_t func, void *arg, size_t stack_size);
/* 从调度器上下文手动恢复一个 ready 状态的协程（原语演示用，一般不直接调用） */
int co_resume(co_t *co);
/* 让出 CPU，回到调度器，当前协程重新进入 ready 队列尾部 */
int co_yield(void);
/* 休眠 ms 毫秒；不在协程中时退化为 nanosleep */
int co_sleep(int ms);
/* 当前正在运行的协程，不在协程中返回 NULL */
co_t *co_current(void);
/* 等待 fd 上的 events（EPOLLIN/EPOLLOUT），超时返回 0，就绪返回事件掩码，出错返回 -1 */
int co_poll(int fd, uint32_t events, int timeout_ms);

/* ---------------- hook ---------------- */
/* 初始化 socket/connect/accept/recv/send/read/write/close 钩子 */
int co_hook_init(void);

#ifdef __cplusplus
}
#endif

#endif /* CO_H */
