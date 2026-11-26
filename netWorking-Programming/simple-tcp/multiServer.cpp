// Multiple threads serer
#include <arpa/inet.h>
#include <iostream>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
const uint16_t PORT = 8080;
int main() {
  // create socket
  try {
    int listendFd = socket(AF_INET, SOCK_STREAM, 0);
    if (listendFd == -1) {
      throw std::string("Failed to create socket");
    }
    // bind socket to port
    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_addr.s_addr = INADDR_ANY;
    serverAddr.sin_port = htons(PORT);
    // set port to reuseable
    int opt = 1;
    if (setsockopt(listendFd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) ==
        -1) {
      throw std::string("Failed to set socket option");
    }
    if (bind(listendFd, (sockaddr *)&serverAddr, sizeof(serverAddr)) == -1) {

      throw std::string("Failed to bind socket to port");
    }
    // listen for connections
    if (listen(listendFd, 10) == -1) {
      throw std::string("Failed to listen for connections");
    }
    // accept connections
    while (true) {
      sockaddr_in clientAddr{};
      socklen_t clientAddrLen = sizeof(clientAddr);
      int connFd = accept(listendFd, (sockaddr *)&clientAddr, &clientAddrLen);
      if (connFd == -1) {
        throw std::string("Failed to accept connection");
      } else {
        std::thread t{[clientAddr, connFd]() {
          try {
            char buffer[1024]{};
            ssize_t bytesRead = recv(connFd, buffer, sizeof(buffer)-1, 0);
            if (bytesRead == -1) {
              throw std::string("Failed to read from socket");
            } else if (bytesRead == 0) {
              throw std::string("Client disconnected");
            } else {
              buffer[bytesRead] = '\0';
              std::cout << "Received message: " << buffer << std::endl;
              std::cout << "the client ip is:" << inet_ntoa(clientAddr.sin_addr)
                        << " "
                        << "the client port is:" << ntohs(clientAddr.sin_port)
                        << std::endl;
              // send response
              std::string response = "Hello from server";
              ssize_t bytesSent =
                  send(connFd, response.c_str(), response.size(), 0);
              close(connFd);
            }
          } catch (const std::exception &e) {
            std::cerr << e.what() << '\n';
          } catch (const std::string &e) {
            std::cerr << e << '\n';
          } catch (...) {
            std::cerr << "Unknown exception" << '\n';
          }
        }};
        t.detach();
      }
    }
  } catch (const std::exception &e) {
    std::cerr << e.what() << '\n';
  } catch (const std::string &e) {
    std::cerr << e << '\n';
  } catch (...) {
    std::cerr << "Unknown exception" << '\n';
  }
}