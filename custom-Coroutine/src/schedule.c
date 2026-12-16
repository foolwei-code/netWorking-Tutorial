#define _GNU_SOURCE
#include "co_internal.h"

#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <time.h>
#include <unistd.h>

#define CO_EPOLL_MAX_EVENTS 1024
#define CO_WAIT_INIT_CAP    1024
#define CO_HEAP_INIT_CAP    64

static pthread_key_t g_sched_key;
static pthread_once_t g_sched_once = PTHREAD_ONCE_INIT;

static void co_sched_key_init(void) {
    pthread_key_create(&g_sched_key, NULL);
}

uint64_t co_now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000ULL + (uint64_t)ts.tv_nsec / 1000ULL;
}

co_schedule_t *co_schedule_get(void) {
    pthread_once(&g_sched_once, co_sched_key_init);
    return (co_schedule_t *)pthread_getspecific(g_sched_key);
}

/* ---------------- ready 队列 ---------------- */

void co_ready_push(co_schedule_t *s, co_t *co) {
    if (co->in_ready) {
        return;
    }
    co->in_ready = 1;
    co->rnext = NULL;
    co->rprev = s->ready_tail;
    if (s->ready_tail) {
        s->ready_tail->rnext = co;
    } else {
        s->ready_head = co;
    }
    s->ready_tail = co;
}

void co_ready_remove(co_schedule_t *s, co_t *co) {
    if (!co->in_ready) {
        return;
    }
    co->in_ready = 0;
    if (co->rprev) {
        co->rprev->rnext = co->rnext;
    } else {
        s->ready_head = co->rnext;
    }
    if (co->rnext) {
        co->rnext->rprev = co->rprev;
    } else {
        s->ready_tail = co->rprev;
    }
    co->rprev = NULL;
    co->rnext = NULL;
}

co_t *co_ready_pop(co_schedule_t *s) {
    co_t *co = s->ready_head;
    if (!co) {
        return NULL;
    }
    co_ready_remove(s, co);
    return co;
}

/* ---------------- sleep 最小堆 ---------------- */

static void co_heap_set(co_schedule_t *s, int i, co_t *co) {
    s->sleep_heap[i] = co;
    co->heap_idx = i;
}

static void co_heap_sift_up(co_schedule_t *s, int i) {
    while (i > 0) {
        int p = (i - 1) / 2;
        if (s->sleep_heap[p]->sleep_until <= s->sleep_heap[i]->sleep_until) {
            break;
        }
        co_t *tmp = s->sleep_heap[p];
        co_heap_set(s, p, s->sleep_heap[i]);
        co_heap_set(s, i, tmp);
        i = p;
    }
}

static void co_heap_sift_down(co_schedule_t *s, int i) {
    for (;;) {
        int l = i * 2 + 1;
        int r = l + 1;
        int m = i;
        if (l < s->sleep_n &&
            s->sleep_heap[l]->sleep_until < s->sleep_heap[m]->sleep_until) {
            m = l;
        }
        if (r < s->sleep_n &&
            s->sleep_heap[r]->sleep_until < s->sleep_heap[m]->sleep_until) {
            m = r;
        }
        if (m == i) {
            break;
        }
        co_t *tmp = s->sleep_heap[m];
        co_heap_set(s, m, s->sleep_heap[i]);
        co_heap_set(s, i, tmp);
        i = m;
    }
}

void co_heap_push(co_schedule_t *s, co_t *co) {
    if (co->heap_idx >= 0) {
        return;
    }
    if (s->sleep_n == s->sleep_cap) {
        int ncap = s->sleep_cap ? s->sleep_cap * 2 : CO_HEAP_INIT_CAP;
        co_t **nh = (co_t **)realloc(s->sleep_heap, (size_t)ncap * sizeof(co_t *));
        if (!nh) {
            return; /* 内存不足时退化为：该协程不会被定时唤醒，但不会崩溃 */
        }
        s->sleep_heap = nh;
        s->sleep_cap = ncap;
    }
    int i = s->sleep_n++;
    co_heap_set(s, i, co);
    co_heap_sift_up(s, i);
}

void co_heap_remove(co_schedule_t *s, co_t *co) {
    int i = co->heap_idx;
    if (i < 0) {
        return;
    }
    co->heap_idx = -1;
    int last = --s->sleep_n;
    if (i == last) {
        return;
    }
    co_heap_set(s, i, s->sleep_heap[last]);
    if (i > 0 && s->sleep_heap[i]->sleep_until < s->sleep_heap[(i - 1) / 2]->sleep_until) {
        co_heap_sift_up(s, i);
    } else {
        co_heap_sift_down(s, i);
    }
}

/* ---------------- wait 表 ---------------- */

static int co_wait_grow(co_schedule_t *s, int fd) {
    if (fd < s->wait_cap) {
        return 0;
    }
    int ncap = s->wait_cap ? s->wait_cap : CO_WAIT_INIT_CAP;
    while (ncap <= fd) {
        ncap <<= 1;
    }
    co_t **nt = (co_t **)realloc(s->wait_table, (size_t)ncap * sizeof(co_t *));
    if (!nt) {
        return -1;
    }
    memset(nt + s->wait_cap, 0, (size_t)(ncap - s->wait_cap) * sizeof(co_t *));
    s->wait_table = nt;
    s->wait_cap = ncap;
    return 0;
}

int co_wait_add(co_schedule_t *s, int fd, co_t *co, uint32_t events) {
    if (co_wait_grow(s, fd) < 0) {
        errno = ENOMEM;
        return -1;
    }
    if (s->wait_table[fd] != NULL) {
        errno = EBUSY; /* 一个 fd 同时只允许一个协程等待 */
        return -1;
    }
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = events;
    ev.data.fd = fd;
    if (epoll_ctl(s->epoll_fd, EPOLL_CTL_ADD, fd, &ev) < 0) {
        if (errno != EEXIST) {
            return -1;
        }
        if (epoll_ctl(s->epoll_fd, EPOLL_CTL_MOD, fd, &ev) < 0) {
            return -1;
        }
    }
    s->wait_table[fd] = co;
    co->wait_fd = fd;
    co->wait_events = events;
    s->nwait++;
    return 0;
}

void co_wait_remove(co_schedule_t *s, int fd) {
    if (fd < 0 || fd >= s->wait_cap) {
        return;
    }
    co_t *co = s->wait_table[fd];
    if (!co) {
        return;
    }
    s->wait_table[fd] = NULL;
    epoll_ctl(s->epoll_fd, EPOLL_CTL_DEL, fd, NULL);
    co->wait_fd = -1;
    if (s->nwait > 0) {
        s->nwait--;
    }
}

/* 把等待 fd 的协程唤醒并移出等待结构（epoll 事件 / close 取消都走这里） */
void co_wake_fd(co_schedule_t *s, int fd, uint32_t events) {
    if (!s || fd < 0 || fd >= s->wait_cap) {
        return;
    }
    co_t *co = s->wait_table[fd];
    if (!co) {
        return;
    }
    co_wait_remove(s, fd);
    if (co->heap_idx >= 0) {
        co_heap_remove(s, co); /* 带超时的等待：取消定时器 */
    }
    co->revents = events;
    co->status = CO_STATUS_READY;
    co_ready_push(s, co);
}

/* ---------------- 超时与 epoll ---------------- */

static void co_wake_expired(co_schedule_t *s) {
    uint64_t now = co_now_us();
    while (s->sleep_n > 0) {
        co_t *co = s->sleep_heap[0];
        if (co->sleep_until > now) {
            break;
        }
        co_heap_remove(s, co);
        if (co->wait_fd >= 0) {
            /* 带超时的等待：取消 fd 等待，revents=0 表示超时 */
            co_wait_remove(s, co->wait_fd);
            co->revents = 0;
        }
        co->status = CO_STATUS_READY;
        co_ready_push(s, co);
    }
}

static int co_compute_timeout_ms(co_schedule_t *s) {
    if (s->sleep_n == 0) {
        return -1; /* 没有定时任务：一直阻塞到 IO 就绪 */
    }
    uint64_t now = co_now_us();
    uint64_t d = s->sleep_heap[0]->sleep_until;
    if (d <= now) {
        return 0;
    }
    uint64_t ms = (d - now + 999ULL) / 1000ULL;
    return ms > (uint64_t)INT_MAX ? INT_MAX : (int)ms;
}

static void co_poll_once(co_schedule_t *s, int timeout_ms) {
    struct epoll_event evs[CO_EPOLL_MAX_EVENTS];
    int n = epoll_wait(s->epoll_fd, evs, CO_EPOLL_MAX_EVENTS, timeout_ms);
    if (n <= 0) {
        return;
    }
    for (int i = 0; i < n; i++) {
        int fd = evs[i].data.fd;
        if (fd == s->event_fd) {
            uint64_t v;
            while (read(s->event_fd, &v, sizeof(v)) == (ssize_t)sizeof(v)) {
                /* drain */
            }
            continue;
        }
        co_wake_fd(s, fd, evs[i].events);
    }
}

/* ---------------- 调度器 ---------------- */

co_schedule_t *co_schedule_create(void) {
    pthread_once(&g_sched_once, co_sched_key_init);
    co_schedule_t *s = (co_schedule_t *)pthread_getspecific(g_sched_key);
    if (s) {
        return s;
    }

    s = (co_schedule_t *)calloc(1, sizeof(*s));
    if (!s) {
        return NULL;
    }
    s->sleep_cap = CO_HEAP_INIT_CAP;
    s->sleep_heap = (co_t **)calloc((size_t)s->sleep_cap, sizeof(co_t *));
    s->wait_cap = CO_WAIT_INIT_CAP;
    s->wait_table = (co_t **)calloc((size_t)s->wait_cap, sizeof(co_t *));
    s->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    s->event_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (!s->sleep_heap || !s->wait_table || s->epoll_fd < 0 || s->event_fd < 0) {
        int e = errno;
        free(s->sleep_heap);
        free(s->wait_table);
        if (s->epoll_fd >= 0) {
            close(s->epoll_fd);
        }
        if (s->event_fd >= 0) {
            close(s->event_fd);
        }
        free(s);
        errno = e;
        return NULL;
    }

    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = EPOLLIN;
    ev.data.fd = s->event_fd;
    if (epoll_ctl(s->epoll_fd, EPOLL_CTL_ADD, s->event_fd, &ev) < 0) {
        int e = errno;
        close(s->epoll_fd);
        close(s->event_fd);
        free(s->sleep_heap);
        free(s->wait_table);
        free(s);
        errno = e;
        return NULL;
    }

    pthread_setspecific(g_sched_key, s);
    return s;
}

void co_schedule_wakeup(co_schedule_t *s) {
    if (!s) {
        s = co_schedule_get();
    }
    if (!s) {
        return;
    }
    uint64_t one = 1;
    ssize_t r = write(s->event_fd, &one, sizeof(one));
    (void)r;
}

int co_schedule_run(void) {
    co_schedule_t *s = co_schedule_get();
    if (!s) {
        errno = EINVAL;
        return -1;
    }
    if (s->current) {
        errno = EINVAL; /* 不允许在协程内嵌套 run */
        return -1;
    }

    s->running = 1;
    while (s->nco > 0) {
        if (!s->ready_head) {
            /* 没有就绪协程：按最近的定时任务计算超时，阻塞在 epoll 上 */
            int timeout = co_compute_timeout_ms(s);
            co_poll_once(s, timeout);
            co_wake_expired(s);
        } else {
            co_wake_expired(s);
            /* 就绪队列非空且有人在等 IO 时，每 16 批做一次非阻塞 poll，避免饿死 IO */
            if (s->nwait > 0 && ++s->spin >= 16) {
                co_poll_once(s, 0);
                co_wake_expired(s);
                s->spin = 0;
            }
        }

        co_t *co;
        while ((co = co_ready_pop(s)) != NULL) {
            s->current = co;
            co->status = CO_STATUS_RUNNING;
            swapcontext(&s->main_ctx, &co->ctx);
            s->current = NULL;
            if (co->status == CO_STATUS_EXITED) {
                co_destroy(s, co);
            }
        }
    }
    s->running = 0;
    return 0;
}

void co_schedule_free(co_schedule_t *s) {
    if (!s) {
        s = co_schedule_get();
    }
    if (!s || s->running) {
        return;
    }
    while (s->ready_head) {
        co_destroy(s, s->ready_head);
    }
    while (s->sleep_n > 0) {
        co_destroy(s, s->sleep_heap[0]);
    }
    for (int fd = 0; fd < s->wait_cap; fd++) {
        if (s->wait_table[fd]) {
            co_destroy(s, s->wait_table[fd]);
        }
    }
    if (s->epoll_fd >= 0) {
        close(s->epoll_fd);
    }
    if (s->event_fd >= 0) {
        close(s->event_fd);
    }
    free(s->sleep_heap);
    free(s->wait_table);
    pthread_setspecific(g_sched_key, NULL);
    free(s);
}
