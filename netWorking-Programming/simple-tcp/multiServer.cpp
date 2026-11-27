// Multiple threads server (fixed)
#include <arpa/inet.h>
#include <cerrno>
#include <csignal>
#include <cstring>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

const uint16_t PORT = 8080;

// 日志互斥锁，防止多线程 std::cout 交错
static std::mutex g_logMutex;

// RAII 管理文件描述符，异常/正常返回都会自动 close
class FdGuard {
public:
  explicit FdGuard(int fd) : fd_(fd) {}
  ~FdGuard() {
    if (fd_ >= 0) {
      ::close(fd_);
    }
  }
  FdGuard(const FdGuard &) = delete;
  FdGuard &operator=(const FdGuard &) = delete;
  FdGuard(FdGuard &&other) noexcept : fd_(other.fd_) { other.fd_ = -1; }
  FdGuard &operator=(FdGuard &&other) noexcept {
    if (this != &other) {
      if (fd_ >= 0)
        ::close(fd_);
      fd_ = other.fd_;
      other.fd_ = -1;
    }
    return *this;
  }
  int get() const { return fd_; }
  int release() {
    int fd = fd_;
    fd_ = -1;
    return fd;
  }

private:
  int fd_;
};

// 发送全部数据，处理短写
static bool sendAll(int fd, const char *data, size_t len) {
  size_t sent = 0;
  while (sent < len) {
    ssize_t n = ::send(fd, data + sent, len - sent, MSG_NOSIGNAL);
    if (n == -1) {
      if (errno == EINTR)
        continue;
      return false;
    }
    if (n == 0)
      return false;
    sent += static_cast<size_t>(n);
  }
  return true;
}

// 单个连接的处理逻辑
static void handleClient(int connFd, sockaddr_in clientAddr) {
  FdGuard guard(connFd); // 任何路径退出都会 close

  try {
    char buffer[1024]{};
    ssize_t bytesRead = ::recv(connFd, buffer, sizeof(buffer) - 1, 0);
    if (bytesRead == -1) {
      if (errno == EINTR)
        return;
      throw std::runtime_error(std::string("recv failed: ") +
                               std::strerror(errno));
    }
    if (bytesRead == 0) {
      // 客户端正常断开，不算错误
      return;
    }
    buffer[bytesRead] = '\0';

    // 线程安全的 IP 转换
    char ipBuf[INET_ADDRSTRLEN]{};
    if (::inet_ntop(AF_INET, &clientAddr.sin_addr, ipBuf, sizeof(ipBuf)) ==
        nullptr) {
      std::strncpy(ipBuf, "unknown", sizeof(ipBuf));
    }

    {
      std::lock_guard<std::mutex> lock(g_logMutex);
      std::cout << "Received message: " << buffer << std::endl;
      std::cout << "the client ip is:" << ipBuf << " "
                << "the client port is:" << ntohs(clientAddr.sin_port)
                << std::endl;
    }

    const std::string response = "Hello from server";
    if (!sendAll(connFd, response.c_str(), response.size())) {
      throw std::runtime_error(std::string("send failed: ") +
                               std::strerror(errno));
    }
  } catch (const std::exception &e) {
    std::lock_guard<std::mutex> lock(g_logMutex);
    std::cerr << "Client handler error: " << e.what() << '\n';
  } catch (...) {
    std::lock_guard<std::mutex> lock(g_logMutex);
    std::cerr << "Client handler error: unknown exception\n";
  }
  // guard 析构时 close(connFd)
}

int main() {
  // 忽略 SIGPIPE，避免 send 到已关闭连接时进程被杀
  std::signal(SIGPIPE, SIG_IGN);

  try {
    // 创建 socket
    int listenFdRaw = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listenFdRaw == -1) {
      throw std::runtime_error(std::string("socket failed: ") +
                               std::strerror(errno));
    }
    FdGuard listenFd(listenFdRaw);

    // 端口复用
    int opt = 1;
    if (::setsockopt(listenFd.get(), SOL_SOCKET, SO_REUSEADDR, &opt,
                     sizeof(opt)) == -1) {
      throw std::runtime_error(std::string("setsockopt failed: ") +
                               std::strerror(errno));
    }

    // bind
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_addr.s_addr = INADDR_ANY;
    serverAddr.sin_port = htons(PORT);
    if (::bind(listenFd.get(), reinterpret_cast<sockaddr *>(&serverAddr),
               sizeof(serverAddr)) == -1) {
      throw std::runtime_error(std::string("bind failed: ") +
                               std::strerror(errno));
    }

    // listen
    if (::listen(listenFd.get(), 128) == -1) {
      throw std::runtime_error(std::string("listen failed: ") +
                               std::strerror(errno));
    }

    {
      std::lock_guard<std::mutex> lock(g_logMutex);
      std::cout << "Server listening on port " << PORT << std::endl;
    }

    // accept 循环
    while (true) {
      sockaddr_in clientAddr{};
      socklen_t clientAddrLen = sizeof(clientAddr);
      int connFd =
          ::accept(listenFd.get(), reinterpret_cast<sockaddr *>(&clientAddr),
                   &clientAddrLen);
      if (connFd == -1) {
        // accept 失败通常是瞬时错误，不应退出主循环
        if (errno == EINTR || errno == ECONNABORTED) {
          continue;
        }
        // EMFILE / ENFILE 等：记录后稍等重试，避免空转
        {
          std::lock_guard<std::mutex> lock(g_logMutex);
          std::cerr << "accept failed: " << std::strerror(errno) << '\n';
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        continue;
      }

      // 新线程处理连接，connFd 的所有权转移给线程内的 FdGuard
      try {
        std::thread t(handleClient, connFd, clientAddr);
        t.detach();
      } catch (const std::exception &e) {
        // 线程创建失败，必须自己关掉 connFd
        ::close(connFd);
        std::lock_guard<std::mutex> lock(g_logMutex);
        std::cerr << "Failed to create thread: " << e.what() << '\n';
      }
    }
  } catch (const std::exception &e) {
    std::lock_guard<std::mutex> lock(g_logMutex);
    std::cerr << "Fatal: " << e.what() << '\n';
    return 1;
  } catch (...) {
    std::lock_guard<std::mutex> lock(g_logMutex);
    std::cerr << "Fatal: unknown exception\n";
    return 1;
  }

  return 0;
}