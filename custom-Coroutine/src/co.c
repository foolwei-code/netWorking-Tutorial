#define _GNU_SOURCE
#include "co_internal.h"

#include <errno.h>
#include <poll.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <ucontext.h>

/*
 * 协程入口跳板：makecontext 无法可靠地传递指针参数（参数类型是 int），
 * 因此这里不传参，统一从 sched->current 取当前协程。
 * 返回后由 uc_link 自动 setcontext 回调度器上下文。
 */
static void co_trampoline(void) {
    co_schedule_t *s = co_schedule_get();
    co_t *co = s ? s->current : NULL;
    if (!co) {
        return;
    }
    co->func(co->arg);
    co->status = CO_STATUS_EXITED;
}

co_t *co_create_ex(co_func_t func, void *arg, size_t stack_size) {
    if (!func) {
        errno = EINVAL;
        return NULL;
    }
    co_schedule_t *s = co_schedule_create();
    if (!s) {
        return NULL;
    }

    size_t ss = stack_size == 0 ? CO_DEFAULT_STACK_SIZE : stack_size;
    if (ss < CO_MIN_STACK_SIZE) {
        ss = CO_MIN_STACK_SIZE;
    }
    ss = (ss + 15u) & ~(size_t)15u;

    co_t *co = (co_t *)calloc(1, sizeof(*co));
    if (!co) {
        return NULL;
    }
    co->stack = malloc(ss);
    if (!co->stack) {
        free(co);
        return NULL;
    }

    co->stack_size = ss;
    co->func = func;
    co->arg = arg;
    co->sched = s;
    co->status = CO_STATUS_READY;
    co->wait_fd = -1;
    co->heap_idx = -1;
    co->id = ++s->next_id;

    if (getcontext(&co->ctx) < 0) {
        int e = errno;
        free(co->stack);
        free(co);
        errno = e;
        return NULL;
    }
    co->ctx.uc_stack.ss_sp = co->stack;
    co->ctx.uc_stack.ss_size = ss;
    co->ctx.uc_link = &s->main_ctx;
    makecontext(&co->ctx, co_trampoline, 0);

    co_ready_push(s, co);
    s->nco++;
    return co;
}

co_t *co_create(co_func_t func, void *arg) {
    return co_create_ex(func, arg, 0);
}

void co_destroy(co_schedule_t *s, co_t *co) {
    if (!s || !co) {
        return;
    }
    if (co->in_ready) {
        co_ready_remove(s, co);
    }
    if (co->wait_fd >= 0) {
        co_wait_remove(s, co->wait_fd);
    }
    if (co->heap_idx >= 0) {
        co_heap_remove(s, co);
    }
    free(co->stack);
    free(co);
    if (s->nco > 0) {
        s->nco--;
    }
}

int co_resume(co_t *co) {
    if (!co) {
        errno = EINVAL;
        return -1;
    }
    co_schedule_t *s = co->sched;
    if (!s || s->current) {
        /* resume 只能在调度器上下文调用，避免覆盖 main_ctx */
        errno = EINVAL;
        return -1;
    }
    if (co->status != CO_STATUS_READY) {
        errno = EINVAL;
        return -1;
    }
    if (co->in_ready) {
        co_ready_remove(s, co);
    }

    s->current = co;
    co->status = CO_STATUS_RUNNING;
    swapcontext(&s->main_ctx, &co->ctx);
    s->current = NULL;

    if (co->status == CO_STATUS_EXITED) {
        co_destroy(s, co);
    }
    return 0;
}

int co_yield(void) {
    co_schedule_t *s = co_schedule_get();
    if (!s || !s->current) {
        errno = EINVAL;
        return -1;
    }
    co_t *co = s->current;
    co->status = CO_STATUS_READY;
    co_ready_push(s, co);
    swapcontext(&co->ctx, &s->main_ctx);
    return 0;
}

int co_sleep(int ms) {
    co_schedule_t *s = co_schedule_get();
    co_t *co = s ? s->current : NULL;
    if (!co) {
        /* 不在协程中：退化为真实休眠 */
        struct timespec ts;
        if (ms < 0) {
            ms = 0;
        }
        ts.tv_sec = ms / 1000;
        ts.tv_nsec = (long)(ms % 1000) * 1000000L;
        nanosleep(&ts, NULL);
        return 0;
    }
    if (ms <= 0) {
        return co_yield();
    }
    co->sleep_until = co_now_us() + (uint64_t)ms * 1000ULL;
    co->status = CO_STATUS_SLEEP;
    co_heap_push(s, co);
    swapcontext(&co->ctx, &s->main_ctx);
    return 0;
}

co_t *co_current(void) {
    co_schedule_t *s = co_schedule_get();
    return s ? s->current : NULL;
}

/* 不在协程中时的 co_poll：直接使用真实 poll */
static int co_poll_fallback(int fd, uint32_t events, int timeout_ms) {
    struct pollfd pfd;
    pfd.fd = fd;
    pfd.events = 0;
    pfd.revents = 0;
    if (events & EPOLLIN) {
        pfd.events |= POLLIN;
    }
    if (events & EPOLLOUT) {
        pfd.events |= POLLOUT;
    }
    if (pfd.events == 0) {
        pfd.events = POLLIN;
    }
    int n;
    do {
        n = poll(&pfd, 1, timeout_ms);
    } while (n < 0 && errno == EINTR);
    if (n < 0) {
        return -1;
    }
    if (n == 0) {
        return 0;
    }
    uint32_t rev = 0;
    if (pfd.revents & (POLLIN | POLLPRI)) {
        rev |= EPOLLIN;
    }
    if (pfd.revents & POLLOUT) {
        rev |= EPOLLOUT;
    }
    if (pfd.revents & POLLERR) {
        rev |= EPOLLERR;
    }
    if (pfd.revents & POLLHUP) {
        rev |= EPOLLHUP;
    }
    if (pfd.revents & POLLNVAL) {
        rev |= EPOLLERR;
    }
    return (int)rev;
}

int co_poll(int fd, uint32_t events, int timeout_ms) {
    co_schedule_t *s = co_schedule_get();
    co_t *co = s ? s->current : NULL;
    if (!co) {
        return co_poll_fallback(fd, events, timeout_ms);
    }
    if (fd < 0) {
        errno = EBADF;
        return -1;
    }
    if (events == 0) {
        events = EPOLLIN;
    }
    if (co_wait_add(s, fd, co, events) < 0) {
        return -1;
    }

    co->status = CO_STATUS_WAIT;
    co->revents = 0;
    if (timeout_ms >= 0) {
        co->sleep_until = co_now_us() + (uint64_t)timeout_ms * 1000ULL;
        co_heap_push(s, co);
    }

    swapcontext(&co->ctx, &s->main_ctx);
    /* 被 IO 事件唤醒：revents 为 epoll 事件；超时唤醒：revents 为 0 */
    return (int)co->revents;
}
