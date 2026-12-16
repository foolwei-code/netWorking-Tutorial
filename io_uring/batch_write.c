/*
 * batch_write.c —— 一次 io_uring_submit 提交 64 个写请求，再批量收割 CQE
 *
 * 对比：
 *   sync 版本：64 次 pwrite() = 64 次系统调用 + 64 次等待
 *   uring 版本：64 个 SQE 一次 enter 提交，内核异步执行，用户态一次收割
 *
 * 编译：gcc -O2 -Wall -Wextra -Werror -D_GNU_SOURCE batch_write.c -luring -o batch_write
 */
#include <errno.h>
#include <fcntl.h>
#include <liburing.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <unistd.h>

#define QD 64
#define BS 4096
#define FILE_SIZE ((size_t)QD * BS)

static double now_ms(void)
{
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return tv.tv_sec * 1000.0 + tv.tv_usec / 1000.0;
}

int main(int argc, char **argv)
{
    const char *path = argc > 1 ? argv[1] : "/tmp/uring_batch_write.txt";
    int fd = open(path, O_CREAT | O_RDWR | O_TRUNC, 0644);
    if (fd < 0) {
        perror("open");
        return 1;
    }
    if (ftruncate(fd, (off_t)FILE_SIZE) < 0) {
        perror("ftruncate");
        close(fd);
        return 1;
    }

    char *buf = malloc(FILE_SIZE);
    if (!buf) {
        close(fd);
        return 1;
    }
    for (int i = 0; i < QD; i++) {
        memset(buf + (size_t)i * BS, 'A' + (i % 26), BS);
    }

    struct io_uring ring;
    int ret = io_uring_queue_init(QD, &ring, 0);
    if (ret < 0) {
        fprintf(stderr, "io_uring_queue_init: %s\n", strerror(-ret));
        free(buf);
        close(fd);
        return 1;
    }

    double t0 = now_ms();
    for (int i = 0; i < QD; i++) {
        struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);
        io_uring_prep_write(sqe, fd, buf + (size_t)i * BS, BS, (off_t)i * BS);
        io_uring_sqe_set_data(sqe, (void *)(intptr_t)i);
    }
    ret = io_uring_submit(&ring); /* 关键：64 个请求只进一次内核 */
    if (ret < 0) {
        fprintf(stderr, "io_uring_submit: %s\n", strerror(-ret));
        io_uring_queue_exit(&ring);
        free(buf);
        close(fd);
        return 1;
    }

    int done = 0, bad = 0;
    while (done < QD) {
        struct io_uring_cqe *cqe = NULL;
        ret = io_uring_wait_cqe(&ring, &cqe);
        if (ret < 0) {
            fprintf(stderr, "io_uring_wait_cqe: %s\n", strerror(-ret));
            bad++;
            break;
        }
        if (cqe->res != BS) {
            fprintf(stderr, "sqe %d write res=%d\n", (int)(intptr_t)io_uring_cqe_get_data(cqe), cqe->res);
            bad++;
        }
        io_uring_cqe_seen(&ring, cqe);
        done++;
    }
    double t1 = now_ms();

    printf("submit=%d done=%d bad=%d elapsed=%.3f ms\n", QD, done, bad, t1 - t0);
    printf("submit 阶段耗时 %.3f ms（%d 个写请求一次系统调用）\n", t1 - t0, QD);

    io_uring_queue_exit(&ring);
    free(buf);
    close(fd);
    return bad == 0 ? 0 : 1;
}
