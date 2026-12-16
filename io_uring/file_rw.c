/*
 * file_rw.c —— 用 liburing 把 openat -> write -> read -> close 全部走异步接口
 *
 * 每个操作都是：prep_xxx 填 SQE -> io_uring_submit 提交 -> wait_cqe 收割结果。
 * 这里一次只挂一个请求，目的是把"提交/完成"两段式流程看清楚。
 *
 * 编译：gcc -O2 -Wall -Wextra -Werror -D_GNU_SOURCE file_rw.c -luring -o file_rw
 */
#include <errno.h>
#include <fcntl.h>
#include <liburing.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define QD 8
#define MSG "hello io_uring\n"

static int wait_cqe(struct io_uring *ring, int expect_res)
{
    struct io_uring_cqe *cqe = NULL;
    int ret = io_uring_wait_cqe(ring, &cqe);
    if (ret < 0) {
        fprintf(stderr, "io_uring_wait_cqe: %s\n", strerror(-ret));
        return ret;
    }
    int res = cqe->res;
    io_uring_cqe_seen(ring, cqe); /* 必须归还 CQE，否则下一次还会读到同一条 */
    if (res < 0) {
        fprintf(stderr, "cqe error: %s\n", strerror(-res));
        return res;
    }
    if (expect_res >= 0 && res != expect_res) {
        fprintf(stderr, "unexpected cqe res=%d expect=%d\n", res, expect_res);
        return -EIO;
    }
    return res;
}

int main(int argc, char **argv)
{
    const char *path = argc > 1 ? argv[1] : "/tmp/uring_file_rw.txt";
    struct io_uring ring;
    int ret = io_uring_queue_init(QD, &ring, 0);
    if (ret < 0) {
        fprintf(stderr, "io_uring_queue_init: %s\n", strerror(-ret));
        return 1;
    }

    /* 1. openat */
    struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);
    io_uring_prep_openat(sqe, AT_FDCWD, path, O_CREAT | O_RDWR | O_TRUNC, 0644);
    io_uring_submit(&ring);
    int fd = wait_cqe(&ring, -1);
    if (fd < 0) {
        io_uring_queue_exit(&ring);
        return 1;
    }
    printf("openat -> fd=%d\n", fd);

    /* 2. write */
    sqe = io_uring_get_sqe(&ring);
    io_uring_prep_write(sqe, fd, MSG, strlen(MSG), 0);
    io_uring_submit(&ring);
    ret = wait_cqe(&ring, (int)strlen(MSG));
    if (ret < 0) {
        io_uring_queue_exit(&ring);
        return 1;
    }
    printf("write  -> %d bytes\n", ret);

    /* 3. read（offset 0） */
    char buf[64] = {0};
    sqe = io_uring_get_sqe(&ring);
    io_uring_prep_read(sqe, fd, buf, sizeof(buf), 0);
    io_uring_submit(&ring);
    ret = wait_cqe(&ring, -1);
    if (ret < 0) {
        io_uring_queue_exit(&ring);
        return 1;
    }
    printf("read   -> %d bytes: %.*s", ret, ret, buf);

    /* 4. close */
    sqe = io_uring_get_sqe(&ring);
    io_uring_prep_close(sqe, fd);
    io_uring_submit(&ring);
    ret = wait_cqe(&ring, 0);
    if (ret < 0) {
        io_uring_queue_exit(&ring);
        return 1;
    }
    printf("close  -> ok\n");

    io_uring_queue_exit(&ring);
    return 0;
}
