cmake_minimum_required(VERSION 3.16)
project(custom-Coroutine C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

add_compile_options(-Wall -Wextra -Werror)

find_package(Threads REQUIRED)

# ---- static library libco.a ----
add_library(co STATIC
    src/co.c
    src/schedule.c
    src/hook.c
)
target_include_directories(co PUBLIC include)
target_link_libraries(co PUBLIC Threads::Threads ${CMAKE_DL_LIBS})

# ---- examples ----
foreach(exe echo_server echo_client sleep_demo)
    add_executable(${exe} examples/${exe}.c)
    target_link_libraries(${exe} PRIVATE co)
endforeach()

# ---- tests ----
foreach(exe test_basic bench_switch bench_create bench_rawctx)
    add_executable(${exe} tests/${exe}.c)
    target_link_libraries(${exe} PRIVATE co)
endforeach()
