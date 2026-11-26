#include <arpa/inet.h>
#include <iostream>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
const std::string serverIp{"127.0.0.1"};
const uint16_t serverPort{8080};
const uint32_t BufferSize{1024};
int main() {
  // 1.create socket
  try {
    int clientFd = socket(AF_INET, SOCK_STREAM, 0);
    if (clientFd == -1) {
      throw std::string("socket create failed");
    }
    // 2.connect server
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(serverPort);
    inet_pton(AF_INET, serverIp.c_str(), &serverAddr.sin_addr);
    if (connect(clientFd, (sockaddr *)&serverAddr, sizeof(serverAddr)) == -1) {
      throw std::string("connect server failed");
    }
    // 3.send and recv
    char buffer[BufferSize]{};
    write(clientFd, "hello", 5);
    read(clientFd, buffer, BufferSize);
    std::cout << buffer << std::endl;
    getchar();
    // 4.close socket
    close(clientFd);
  } catch (const std::exception &e) {
    std::cerr << e.what() << '\n';
  } catch (const std::string &e) {
    std::cerr << e << '\n';
  } catch (...) {
    std::cerr << "Unknown error" << '\n';
  }
}