# io_uring 示例与压测

配套两篇博客的完整代码（Ubuntu 24.04 / 内核 6.8 / liburing 2.5 / fio 3.36）。

## 文件

| 文件 | 说明 |
|---|---|
| `file_rw.c` | 用 liburing 依次异步完成 openat → write → read → close，看清"填 SQE → submit → 收 CQE" |
| `batch_write.c` | 64 个写请求一次 `io_uring_submit` 提交、批量收割 CQE |
| `uring_tcp_server.c` | liburing 版单线程回显服务器：accept / recv / send / close 全部走 SQE，按 CQE 驱动状态机 |
| `epoll_tcp_server.c` | 对等的 epoll（LT）回显服务器，作为对照组 |
| `test_qps_tcpclient.c` | 多线程 TCP 压测客户端：`-s -p -t -c -n -b -m long|short` |
| `fio/posix.fio` `fio/libaio.fio` `fio/uring.fio` | 文件 IO 对比：16KB 随机写，psync / libaio / io_uring |

## 编译

依赖：CMake 3.16+、GCC、liburing 2.5+（`pkg-config` 可发现）、pthread；压测另需 fio 3.36+。

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build
```

可执行文件生成在 `build/` 目录下。

> 提示：`CMAKE_BUILD_TYPE=Release` 与源码里既有的 `-O2 -g -Wall -Wextra -Werror` 互不冲突，
> 如不指定构建类型也按同样的编译选项输出。

## 运行

```bash
./build/file_rw
./build/batch_write

ulimit -n 65535
./build/uring_tcp_server 9999 &
./build/epoll_tcp_server 2048 &

# 长连接：16 线程 × 每线程 320 连接 = 5120 连接，共 100 万次 64B 回显
./build/test_qps_tcpclient -s 127.0.0.1 -p 9999 -t 16 -c 320 -n 1000000 -b 64
./build/test_qps_tcpclient -s 127.0.0.1 -p 2048 -t 16 -c 320 -n 1000000 -b 64

# 短连接：每个请求 connect + send/recv + close
./build/test_qps_tcpclient -s 127.0.0.1 -p 9999 -t 16 -c 1 -n 200000 -m short

# 文件 IO（每项 10 秒，测试文件 /tmp/fio_uring_testfile，1GB，direct=1）
cmake --build build --target fio-bench
```

## 实测结果（4 核 8GB，客户端与服务端同机 loopback）

### 文件 IO：fio 16KB randwrite iodepth=64 direct=1

| 引擎 | IOPS | 带宽 | 50% 延迟 |
|---|---|---|---|
| psync（iodepth 1） | 1972 | 30.8 MiB/s | 0.47 ms |
| libaio（iodepth 64） | 3884 | 60.7 MiB/s | 6.3 ms |
| io_uring（iodepth 64） | 3872 | 60.5 MiB/s | 6.0 ms |

512B randwrite：psync 1370 IOPS（685 KiB/s）、libaio 3025 IOPS（1513 KiB/s）、io_uring 3675 IOPS（1838 KiB/s）。

### TCP 回显 QPS（long 模式：16 线程 × 320 连接，100 万请求，64B）

| 服务端 | 第 1 次 | 第 2 次 |
|---|---|---|
| epoll | 51.6k QPS | 54.9k QPS |
| io_uring | 63.2k QPS | 66.3k QPS |

包长 64 / 128 / 256 / 512B（50 万请求）：io_uring 65.8k / 66.3k / 64.7k / 62.5k，epoll 55.2k / 52.5k / 52.2k / 54.1k。

短连接（16 线程，20 万次 connect+echo+close）：io_uring 14.8k QPS，epoll 20.3k QPS。

1 万连接建立 + 每连接 1 次回显（50 线程 × 200 连接）：io_uring 515 ms，epoll 585 ms。
