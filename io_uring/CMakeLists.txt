cmake_minimum_required(VERSION 3.16)

project(io_uring_demo C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)

add_compile_options(-O2 -g -Wall -Wextra -Werror -D_GNU_SOURCE)

find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(URING REQUIRED IMPORTED_TARGET liburing)

# liburing 示例
add_executable(file_rw file_rw.c)
target_link_libraries(file_rw PRIVATE PkgConfig::URING)

add_executable(batch_write batch_write.c)
target_link_libraries(batch_write PRIVATE PkgConfig::URING)

add_executable(uring_tcp_server uring_tcp_server.c)
target_link_libraries(uring_tcp_server PRIVATE PkgConfig::URING)

# 对照组 / 压测客户端
add_executable(epoll_tcp_server epoll_tcp_server.c)

add_executable(test_qps_tcpclient test_qps_tcpclient.c)
target_link_libraries(test_qps_tcpclient PRIVATE Threads::Threads)

# 文件 IO 对比：同一个 16KB 随机写负载，分别用 psync / libaio / io_uring
add_custom_target(fio-bench
    COMMAND fio ${CMAKE_SOURCE_DIR}/fio/posix.fio
    COMMAND fio ${CMAKE_SOURCE_DIR}/fio/libaio.fio
    COMMAND fio ${CMAKE_SOURCE_DIR}/fio/uring.fio
    WORKING_DIRECTORY ${CMAKE_SOURCE_DIR}
    USES_TERMINAL
    COMMENT "Running fio benchmarks"
)
