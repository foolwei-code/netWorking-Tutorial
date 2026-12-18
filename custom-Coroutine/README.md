# custom-Coroutine

基于 `ucontext` 的单线程协程库（参考 NtyCo 的调度器设计，去掉了汇编切换与共享栈拷贝）。

## 特性

- 每个协程拥有独立的 `ucontext_t` 与独立栈，`swapcontext` 直接完成上下文切换，切换时不做栈拷贝。
- 调度器三容器：`ready` 双向链表（FIFO）、`sleep` 最小堆（按到期时间）、`wait` 数组（按 fd 索引）+ `epoll`。
- 钩子层：通过 `dlsym(RTLD_NEXT)` 拦截 `socket/connect/accept/recv/send/read/write/close`，协程内可以写同步风格的网络代码。
- 调度器通过 `pthread_key_t` 绑定线程，每个线程一个调度器，多线程天然无锁隔离。
- 每个协程一个调度器上下文 `main_ctx` 作为 `uc_link`，协程函数返回自动回到调度器并释放栈和结构体。
- `co_poll` 支持超时（协程同时挂 sleep 堆与 wait 表），`close` 会取消并唤醒等待该 fd 的协程。

## 目录

```
include/co.h          公共 API
src/co_internal.h     内部结构与函数声明
src/co.c              协程创建/销毁、resume/yield/sleep/poll
src/schedule.c        调度器、ready 队列、sleep 堆、wait 表、epoll
src/hook.c            socket/connect/accept/recv/send/read/write/close 钩子
examples/echo_server.c  协程 echo 服务器
examples/echo_client.c  协程 echo 客户端
examples/sleep_demo.c   原语与定时器演示
tests/test_basic.c      功能测试
tests/bench_switch.c    切换性能测试
tests/bench_create.c    创建/内存测试
```

## 构建

使用 CMake：

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

产物输出到 `build/`：静态库 `build/libco.a`，示例与测试的可执行文件 `build/echo_server`、`build/echo_client`、`build/sleep_demo`、`build/test_basic`、`build/bench_switch`、`build/bench_create`、`build/bench_rawctx`。

> 也保留了 `make` 方式（`Makefile`），两种构建可任选其一。

## API

| 函数 | 说明 |
| --- | --- |
| `co_schedule_create()` | 创建并绑定当前线程调度器（已存在则返回） |
| `co_schedule_run()` | 运行调度器直到所有协程退出 |
| `co_schedule_free()` | 释放调度器 |
| `co_create(func, arg)` | 创建协程，默认 64KB 栈，进入 ready 队列 |
| `co_create_ex(func, arg, stack_size)` | 指定栈大小创建协程 |
| `co_resume(co)` | 从调度器上下文手动恢复 ready 协程 |
| `co_yield()` | 让出 CPU，回到调度器并重新进入 ready 队列 |
| `co_sleep(ms)` | 协程休眠 ms 毫秒（非协程上下文退化为 nanosleep） |
| `co_poll(fd, events, timeout_ms)` | 等待 fd 事件，超时返回 0，就绪返回事件掩码 |
| `co_current()` | 当前协程，非协程上下文返回 NULL |
| `co_hook_init()` | 初始化系统调用钩子 |

## 运行

```sh
./build/sleep_demo
./build/test_basic
./build/bench_switch 100 100000
./build/bench_create 100000 64

# 终端 1
./build/echo_server 8888
# 终端 2
./build/echo_client 127.0.0.1 8888 1000
```

## 与 NtyCo 的差异

| 项 | NtyCo (ucontext 路径) | custom-Coroutine |
| --- | --- | --- |
| 上下文切换 | 汇编为主；ucontext 路径需在共享栈与协程栈之间 `_save_stack/_load_stack` 拷贝 | 每协程独立栈 + `swapcontext`，无拷贝 |
| 栈管理 | 预分配 128KB 堆内存 | `malloc` 分配，大小可配，退出自动释放 |
| 定时容器 | 红黑树 | 最小堆（按到期时间） |
| wait 表查找 | 红黑树按 fd 查找 | 按 fd 索引的数组 |
| epoll 超时换算 | `usecs % 1000 * 1000`（bug，应为 `% 1000000`） | 微秒向上取整到毫秒，正确 |
| `co_poll` 返回值 | 固定返回 nfds，不填 revents | 返回真实 epoll 事件掩码，超时返回 0 |
| `close` | 空实现 | 透传并唤醒等待该 fd 的协程 |
| 多线程 | 每线程调度器 | 每线程调度器（`pthread_key_t`） |

## 限制

- 单个 fd 同一时刻只支持一个协程等待（重复等待返回 `EBUSY`）。
- 钩子依赖动态链接与 `-ldl`；`co_hook_init()` 需在创建 socket 前调用。
- 协程函数返回后句柄即失效（自动释放）。
- 协程之间是非抢占式协作调度，CPU 密集循环需要主动 `co_yield()`。
