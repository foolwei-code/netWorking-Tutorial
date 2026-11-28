#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>

constexpr uint16_t kServerPort = 8080;
constexpr uint32_t kBufferSize = 1024;

struct Connector;

using Handler = void (*)(int, Connector &);

// 前向声明：acceptCallback 中会用到
void readCallback(int fd, Connector &conn);
void writeCallback(int fd, Connector &conn);

// ---------- 全局 epoll fd（简单起见，生产可用单例封装） ----------
int g_epoll_fd = -1;

// ---------- Connector ----------
struct Connector {
  int fd_;
  std::array<char, kBufferSize> readBuffer_{};
  std::array<char, kBufferSize> writeBuffer_{};
  int readLen_ = 0;
  int writeLen_ = 0;
  bool is_listen_ = false;
  bool closed_ = false; // close_conn 已摘除并关闭 fd，等待事件循环 delete

  Handler readHandler_ = nullptr;
  Handler writeHandler_ = nullptr;
  Handler acceptHandler_ = nullptr;

  explicit Connector(int fd) : fd_(fd) {}
  ~Connector() {
    if (fd_ >= 0) {
      close(fd_);
    }
  }
  Connector(const Connector &) = delete;
  Connector &operator=(const Connector &) = delete;
};

// ---------- 工具函数 ----------
static bool set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1)
    return false;
  return fcntl(fd, F_SETFL, flags | O_NONBLOCK) != -1;
}

static bool epoll_add(int fd, uint32_t events, void *ptr) {
  epoll_event ev{};
  ev.events = events;
  ev.data.ptr = ptr;
  return epoll_ctl(g_epoll_fd, EPOLL_CTL_ADD, fd, &ev) != -1;
}

static bool epoll_mod(int fd, uint32_t events, void *ptr) {
  epoll_event ev{};
  ev.events = events;
  ev.data.ptr = ptr;
  return epoll_ctl(g_epoll_fd, EPOLL_CTL_MOD, fd, &ev) != -1;
}

// 关闭连接：从 epoll 摘除 + 关闭 fd，并标记 closed。
// 这里不 delete：由事件循环统一释放，防止 handler 内释放导致悬垂指针。
static void close_conn(Connector *conn) {
  if (conn->closed_)
    return;
  epoll_ctl(g_epoll_fd, EPOLL_CTL_DEL, conn->fd_, nullptr);
  close(conn->fd_);
  conn->fd_ = -1;
  conn->closed_ = true;
}

// ---------- 回调 ----------
void acceptCallback(int listen_fd, Connector & /*listenConn*/) {
  // 一次 accept 循环，处理多个就绪连接（LT 下也可只 accept 一个，这里更稳）
  while (true) {
    sockaddr_in client_addr{};
    socklen_t len = sizeof(client_addr);
    int client_fd =
        accept(listen_fd, reinterpret_cast<sockaddr *>(&client_addr), &len);
    if (client_fd == -1) {
      if (errno == EAGAIN || errno == EWOULDBLOCK)
        break; // 没有更多
      if (errno == EINTR)
        continue;
      std::cerr << "accept error: " << std::strerror(errno) << "\n";
      break;
    }
    if (!set_nonblocking(client_fd)) {
      close(client_fd);
      continue;
    }
    auto *conn = new Connector(client_fd);
    conn->readHandler_ = readCallback;
    conn->writeHandler_ = writeCallback;

    if (!epoll_add(client_fd, EPOLLIN, conn)) {
      std::cerr << "epoll_add client failed: " << std::strerror(errno) << "\n";
      close_conn(conn);
      delete conn;
      continue;
    }
  }
}

void readCallback(int fd, Connector &conn) {
  ssize_t n = read(fd, conn.readBuffer_.data(), kBufferSize);
  if (n == -1) {
    if (errno == EAGAIN || errno == EWOULDBLOCK)
      return; // 正常，等下次
    if (errno == EINTR)
      return;
    std::cerr << "read error: " << std::strerror(errno) << "\n";
    close_conn(&conn);
    return;
  }
  if (n == 0) { // 对端关闭
    close_conn(&conn);
    return;
  }

  conn.readLen_ = static_cast<int>(n);
  std::string resposne = "HTTP/1.1 200 OK\r\n"
                         "Content-Length: 2\r\n"
                         "Content-Type: text/plain\r\n"
                         "\r\n"
                         "OK";
  // 简单 echo：把读到的数据放进写缓冲，注册 EPOLLOUT
  std::memcpy(conn.writeBuffer_.data(), resposne.data(), resposne.size());
  conn.writeLen_ = static_cast<int>(resposne.size());

  if (!epoll_mod(fd, EPOLLOUT, &conn)) {
    std::cerr << "epoll_mod EPOLLOUT failed: " << std::strerror(errno) << "\n";
    close_conn(&conn);
  }
}

void writeCallback(int fd, Connector &conn) {
  ssize_t n = write(fd, conn.writeBuffer_.data(), conn.writeLen_);
  if (n == -1) {
    if (errno == EAGAIN || errno == EWOULDBLOCK)
      return;
    if (errno == EINTR)
      return;
    std::cerr << "write error: " << std::strerror(errno) << "\n";
    close_conn(&conn);
    return;
  }
  conn.writeLen_ -= static_cast<int>(n);
  if (conn.writeLen_ > 0) {
    // 还有剩余，移动未写部分到开头，继续等 EPOLLOUT
    std::memmove(conn.writeBuffer_.data(), conn.writeBuffer_.data() + n,
                 conn.writeLen_);
    return;
  }
  // 写完了，切回只读
  if (!epoll_mod(fd, EPOLLIN, &conn)) {
    std::cerr << "epoll_mod EPOLLIN failed: " << std::strerror(errno) << "\n";
    close_conn(&conn);
  }
}

// ---------- 初始化 listen socket ----------
static int create_listen_socket(uint16_t port) {
  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd == -1)
    throw std::runtime_error("socket: " + std::string(std::strerror(errno)));

  int opt = 1;
  if (setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) == -1) {
    close(fd);
    throw std::runtime_error("setsockopt: " +
                             std::string(std::strerror(errno)));
  }
  if (!set_nonblocking(fd)) {
    close(fd);
    throw std::runtime_error("set_nonblocking: " +
                             std::string(std::strerror(errno)));
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = INADDR_ANY;
  addr.sin_port = htons(port);
  if (bind(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) == -1) {
    close(fd);
    throw std::runtime_error("bind: " + std::string(std::strerror(errno)));
  }
  if (listen(fd, SOMAXCONN) == -1) {
    close(fd);
    throw std::runtime_error("listen: " + std::string(std::strerror(errno)));
  }
  return fd;
}

// ---------- main ----------
int main() {
  try {
    g_epoll_fd = epoll_create1(0);
    if (g_epoll_fd == -1)
      throw std::runtime_error("epoll_create1 failed");
    // 监听10个端口
    for (int i = 0; i < 10; i++) {
      int listen_fd = create_listen_socket(kServerPort + i);

      auto *listen_conn = new Connector(listen_fd);
      listen_conn->is_listen_ = true;
      listen_conn->acceptHandler_ = acceptCallback;

      if (!epoll_add(listen_fd, EPOLLIN, listen_conn)) {
        delete listen_conn; // 析构函数会关闭 listen_fd
        throw std::runtime_error("epoll_add listen failed");
      }

      std::cout << "server listening on port " << kServerPort + i << "\n";
    }

    std::array<epoll_event, 64> events{};
    while (true) {
      int nready = epoll_wait(g_epoll_fd, events.data(),
                              static_cast<int>(events.size()), -1);
      if (nready == -1) {
        if (errno == EINTR)
          continue;
        throw std::runtime_error("epoll_wait: " +
                                 std::string(std::strerror(errno)));
      }
      for (int i = 0; i < nready; ++i) {
        auto *conn = static_cast<Connector *>(events[i].data.ptr);
        if (!conn)
          continue;
        int fd = conn->fd_;

        if (events[i].events & (EPOLLERR | EPOLLHUP)) {
          close_conn(conn);
          delete conn;
          continue;
        }
        if (events[i].events & EPOLLIN) {
          // listen fd 只有 acceptHandler_，普通连接只有 readHandler_
          if (conn->acceptHandler_)
            conn->acceptHandler_(fd, *conn);
          else if (conn->readHandler_)
            conn->readHandler_(fd, *conn);
        } else {
          if (conn->writeHandler_)
            conn->writeHandler_(fd, *conn);
        }
        // handler 里可能调用了 close_conn（只摘除+标记，不释放），
        // 统一在这里 delete，避免 handler 内 delete 导致悬垂指针
        if (conn->closed_) {
          delete conn;
        }
      }
    }
  } catch (const std::exception &e) {
    std::cerr << "fatal: " << e.what() << "\n";
    if (g_epoll_fd != -1) {
      close(g_epoll_fd);
      g_epoll_fd = -1;
    }
    return 1;
  }
}