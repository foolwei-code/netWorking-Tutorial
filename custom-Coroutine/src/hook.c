#define _GNU_SOURCE
#undef _FORTIFY_SOURCE
#include "co_internal.h"

#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

/*
 * 钩子层：把阻塞的 socket/connect/accept/recv/send/read/write 替换成
 * "非阻塞系统调用 + EAGAIN 时 co_poll 让出" 的协程版本。
 * 真实系统调用通过 dlsym(RTLD_NEXT, ...) 拿到，需要 -ldl（glibc 2.34+ 已在 libc 中）。
 */

static int (*real_socket)(int, int, int);
static int (*real_connect)(int, const struct sockaddr *, socklen_t);
static int (*real_accept)(int, struct sockaddr *, socklen_t *);
static ssize_t (*real_recv)(int, void *, size_t, int);
static ssize_t (*real_send)(int, const void *, size_t, int);
static ssize_t (*real_read)(int, void *, size_t);
static ssize_t (*real_write)(int, const void *, size_t);
static int (*real_close)(int);

#define CO_RESOLVE(field, sym)                                   \
    do {                                                         \
        if (!(field)) {                                          \
            *(void **)(&(field)) = dlsym(RTLD_NEXT, sym);        \
        }                                                        \
        if (!(field)) {                                          \
            errno = ENOSYS;                                      \
            return -1;                                           \
        }                                                        \
    } while (0)

int co_hook_init(void) {
    if (!real_socket) {
        *(void **)(&real_socket) = dlsym(RTLD_NEXT, "socket");
    }
    if (!real_connect) {
        *(void **)(&real_connect) = dlsym(RTLD_NEXT, "connect");
    }
    if (!real_accept) {
        *(void **)(&real_accept) = dlsym(RTLD_NEXT, "accept");
    }
    if (!real_recv) {
        *(void **)(&real_recv) = dlsym(RTLD_NEXT, "recv");
    }
    if (!real_send) {
        *(void **)(&real_send) = dlsym(RTLD_NEXT, "send");
    }
    if (!real_read) {
        *(void **)(&real_read) = dlsym(RTLD_NEXT, "read");
    }
    if (!real_write) {
        *(void **)(&real_write) = dlsym(RTLD_NEXT, "write");
    }
    if (!real_close) {
        *(void **)(&real_close) = dlsym(RTLD_NEXT, "close");
    }
    if (!real_socket || !real_connect || !real_accept || !real_recv || !real_send ||
        !real_read || !real_write || !real_close) {
        errno = ENOSYS;
        return -1;
    }
    return 0;
}

static int co_set_nonblock(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return -1;
    }
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

int socket(int domain, int type, int protocol) {
    CO_RESOLVE(real_socket, "socket");
    int fd = real_socket(domain, type, protocol);
    if (fd < 0) {
        return fd;
    }
    if (co_set_nonblock(fd) < 0) {
        /* 设置非阻塞失败也不影响创建，后续等待路径会报错 */
    }
    return fd;
}

int connect(int sockfd, const struct sockaddr *addr, socklen_t addrlen) {
    CO_RESOLVE(real_connect, "connect");
    co_t *co = co_current();
    if (!co) {
        return real_connect(sockfd, addr, addrlen);
    }
    int ret = real_connect(sockfd, addr, addrlen);
    if (ret == 0) {
        return 0;
    }
    if (errno != EINPROGRESS) {
        return -1;
    }
    int ev = co_poll(sockfd, EPOLLOUT, -1);
    if (ev < 0) {
        return -1;
    }
    if (ev == 0) {
        errno = ETIMEDOUT;
        return -1;
    }
    int err = 0;
    socklen_t elen = sizeof(err);
    if (getsockopt(sockfd, SOL_SOCKET, SO_ERROR, &err, &elen) < 0) {
        return -1;
    }
    if (err != 0) {
        errno = err;
        return -1;
    }
    return 0;
}

int accept(int sockfd, struct sockaddr *addr, socklen_t *addrlen) {
    CO_RESOLVE(real_accept, "accept");
    co_t *co = co_current();
    if (!co) {
        return real_accept(sockfd, addr, addrlen);
    }
    for (;;) {
        int cfd = real_accept(sockfd, addr, addrlen);
        if (cfd >= 0) {
            if (co_set_nonblock(cfd) < 0) {
                /* ignore */
            }
            return cfd;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (co_poll(sockfd, EPOLLIN, -1) < 0) {
                return -1;
            }
            continue;
        }
        if (errno == EINTR) {
            continue;
        }
        return -1;
    }
}

ssize_t recv(int sockfd, void *buf, size_t len, int flags) {
    CO_RESOLVE(real_recv, "recv");
    co_t *co = co_current();
    if (!co || (flags & MSG_DONTWAIT)) {
        return real_recv(sockfd, buf, len, flags);
    }
    for (;;) {
        ssize_t n = real_recv(sockfd, buf, len, flags);
        if (n >= 0) {
            return n;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (co_poll(sockfd, EPOLLIN, -1) < 0) {
                return -1;
            }
            continue;
        }
        if (errno == EINTR) {
            continue;
        }
        return -1;
    }
}

ssize_t send(int sockfd, const void *buf, size_t len, int flags) {
    CO_RESOLVE(real_send, "send");
    co_t *co = co_current();
    if (!co || (flags & MSG_DONTWAIT)) {
        return real_send(sockfd, buf, len, flags);
    }
    for (;;) {
        ssize_t n = real_send(sockfd, buf, len, flags);
        if (n >= 0) {
            return n;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (co_poll(sockfd, EPOLLOUT, -1) < 0) {
                return -1;
            }
            continue;
        }
        if (errno == EINTR) {
            continue;
        }
        return -1;
    }
}

ssize_t read(int fd, void *buf, size_t count) {
    CO_RESOLVE(real_read, "read");
    co_t *co = co_current();
    if (!co) {
        return real_read(fd, buf, count);
    }
    for (;;) {
        ssize_t n = real_read(fd, buf, count);
        if (n >= 0) {
            return n;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (co_poll(fd, EPOLLIN, -1) < 0) {
                return -1;
            }
            continue;
        }
        if (errno == EINTR) {
            continue;
        }
        return -1;
    }
}

ssize_t write(int fd, const void *buf, size_t count) {
    CO_RESOLVE(real_write, "write");
    co_t *co = co_current();
    if (!co) {
        return real_write(fd, buf, count);
    }
    for (;;) {
        ssize_t n = real_write(fd, buf, count);
        if (n >= 0) {
            return n;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (co_poll(fd, EPOLLOUT, -1) < 0) {
                return -1;
            }
            continue;
        }
        if (errno == EINTR) {
            continue;
        }
        return -1;
    }
}

/*
 * Ubuntu 的 gcc 默认开启 _FORTIFY_SOURCE，glibc 头文件会把
 * recv()/read() 内联重定向到 __recv_chk()/__read_chk()，绕过我们的钩子。
 * 这里补上这两个 * _chk 符号，转发到钩子版本的 recv()/read()。
 */
extern void __chk_fail(void) __attribute__((__noreturn__));

ssize_t __recv_chk(int fd, void *buf, size_t len, size_t buflen, int flags) {
    if (len > buflen) {
        __chk_fail();
    }
    return recv(fd, buf, len, flags);
}

ssize_t __read_chk(int fd, void *buf, size_t nbytes, size_t buflen) {
    if (nbytes > buflen) {
        __chk_fail();
    }
    return read(fd, buf, nbytes);
}

int close(int fd) {
    CO_RESOLVE(real_close, "close");
    co_schedule_t *s = co_schedule_get();
    if (s) {
        /* 若还有协程在等待这个 fd，唤醒它并让上层收到错误事件，避免永久挂起 */
        co_wake_fd(s, fd, EPOLLERR | EPOLLHUP);
    }
    return real_close(fd);
}
