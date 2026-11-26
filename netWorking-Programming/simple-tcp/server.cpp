#include <arpa/inet.h>
#include <iostream>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
const uint16_t ServerPort = 8080;
const uint32_t BufferSize = 1024;
int main() {
  // 1.create socket
  try {
    int listenFd = socket(AF_INET, SOCK_STREAM, 0);
    if (listenFd == -1) {
      throw std::string("socket() failed");
    }
    // 2.bind
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(ServerPort);
    serverAddr.sin_addr.s_addr = htonl(INADDR_ANY);
    int flag = bind(listenFd, (sockaddr *)&serverAddr, sizeof(serverAddr));
    if (flag == -1) {
      throw std::string("bind() failed");
    }
    // 3.listen
    flag = listen(listenFd, 5);
    if (flag == -1) {
      throw std::string("listen() failed");
    }
    // 4.accept
    sockaddr_in clientAddr{};
    socklen_t clientAddrLen = sizeof(clientAddr);
    int connFd = accept(listenFd, (sockaddr *)&clientAddr, &clientAddrLen);
    if (connFd == -1) {
      throw std::string("accept() failed");
    }
    while (true) {
      char buffer[BufferSize]{};
      // 5.read
      ssize_t readSize = read(connFd, buffer, BufferSize);
      if (readSize == -1) {
        throw std::string("read() failed");
      } else if (readSize == 0) {
        break;
      }
      std::cout << buffer << std::endl;
      std::cout<<"the client ip is "<<inet_ntoa(clientAddr.sin_addr)<<" and the port is "<<ntohs(clientAddr.sin_port)<<std::endl;
      // 6.write
      write(connFd, buffer, readSize);
    }
    // 7.close
    close(connFd);
    close(listenFd);
  } catch (const std::exception &e) {
    std::cerr << e.what() << std::endl;
  } catch (const std::string &e) {
    std::cerr << e << std::endl;
  } catch (...) {
    std::cerr << "Unknown error" << std::endl;
  }
}