CC      := gcc
CFLAGS  := -O2 -g -Wall -Wextra -Werror -D_GNU_SOURCE
LDLIBS  := -luring -lpthread

BINS := file_rw batch_write uring_tcp_server epoll_tcp_server test_qps_tcpclient

.PHONY: all clean fio-bench

all: $(BINS)

%: %.c
	$(CC) $(CFLAGS) -o $@ $< $(LDLIBS)

# 文件 IO 对比：同一个 16KB 随机写负载，分别用 psync / libaio / io_uring
fio-bench:
	fio fio/posix.fio
	fio fio/libaio.fio
	fio fio/uring.fio

clean:
	rm -f $(BINS)
