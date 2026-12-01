# Reactor架构

## 1.Reactor 是什么

Reactor（反应堆）是一种事件驱动的并发网络编程模式。它的核心思想是：由一个事件循环（event loop）统一监听所有 I/O 事件，事件就绪后分发（dispatch）给对应的回调函数处理。程序不是"主动去问"哪个 fd 有数据（那样要轮询），而是"被动地被通知"——所以叫 Reactor（反应堆）。

## 2.Reactor 的核心组件

一个典型的 Reactor 由四部分组成：

| 组件                                | 职责                                                                                           |
| ----------------------------------- | ---------------------------------------------------------------------------------------------- |
| **Reactor（事件循环）**             | 调用 `epoll_wait` 阻塞等待事件，拿到就绪列表后逐个分发。通常只有一个线程，是单线程模型的核心。 |
| **Demultiplexer（事件多路分发器）** | 底层就是 `epoll` / `poll` / `select`，负责把多个 fd 上的事件"多路复用"到一次等待调用上。       |
| **Handler（事件处理器）**           | 每个 fd 绑定的回调，负责处理具体 I/O 和业务逻辑。                                              |
| **Acceptor（连接接收器）**          | 专门处理监听 socket 上的连接建立，调用 `accept` 创建新连接并注册到 Reactor                     |

## 3.Reacto架构的分类

### 1.单线程单Reactor

工作流程

1. 注册**：启动时创建 listen socket，epoll_add` 注册 `EPOLLIN`，`data.ptr` 指向 `Connection`（`is_listening = true`，`acceptHandler_` 已设）。

2. **等待**：Reactor 调 `epoll_wait` 阻塞。

3. **分发**：有新连接到来，`epoll_wait` 返回，取 `events[i].data.ptr` 得到 `Connection*`。

4. **处理**：根据 `acceptHandler_` 是否为空判断是监听 fd 还是普通连接——这正是 Reactor 的"分发"逻辑。监听 fd 走 `acceptCallback`，循环 `accept` 并把每个新 fd 注册进 epoll。

5. **数据就绪**：普通连接的 `EPOLLIN` 触发 `readCallback`，读到数据后把响应写进 `writeBuffer_`，`epoll_mod` 改成 `EPOLLOUT`。

6. **可写**：`writeCallback` 写完再 `epoll_mod` 改回 `EPOLLIN`
