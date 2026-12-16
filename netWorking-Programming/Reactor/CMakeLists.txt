find_package(Threads REQUIRED)

add_executable(single_thread-single_reactor single_thread-single_reactor.c)
add_executable(single_reactor-multi_thread single_reactor-multi_thread.c)
add_executable(main_sub-reactor main_sub-reactor.c)
add_executable(main_sub-reactor-muduo main_sub-reactor-muduo.c)

target_link_libraries(single_reactor-multi_thread PRIVATE Threads::Threads)
target_link_libraries(main_sub-reactor PRIVATE Threads::Threads)
target_link_libraries(main_sub-reactor-muduo PRIVATE Threads::Threads)
