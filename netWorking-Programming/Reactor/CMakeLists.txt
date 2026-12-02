cmake_minimum_required(VERSION 3.10)
project(Reactor C)

find_package(Threads REQUIRED)

add_executable(Reactor1 Reactor1.c)
add_executable(Reactor2 Reactor2.c)
add_executable(Reactor3 Reactor3.c)

target_link_libraries(Reactor2 PRIVATE Threads::Threads)
target_link_libraries(Reactor3 PRIVATE Threads::Threads)
