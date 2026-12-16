CC      ?= gcc
CFLAGS  ?= -O2 -g -Wall -Wextra -Werror -Iinclude
LDFLAGS ?= -pthread -ldl

LIB      := libco.a
SRCS     := src/co.c src/schedule.c src/hook.c
OBJS     := $(SRCS:.c=.o)
EXAMPLES := examples/echo_server examples/echo_client examples/sleep_demo
TESTS    := tests/test_basic tests/bench_switch tests/bench_create tests/bench_rawctx

all: $(LIB) $(EXAMPLES) $(TESTS)

$(LIB): $(OBJS)
	ar rcs $@ $^

%.o: %.c include/co.h src/co_internal.h
	$(CC) $(CFLAGS) -c $< -o $@

examples/%: examples/%.c $(LIB)
	$(CC) $(CFLAGS) $< $(LIB) $(LDFLAGS) -o $@

tests/%: tests/%.c $(LIB)
	$(CC) $(CFLAGS) $< $(LIB) $(LDFLAGS) -o $@

clean:
	rm -f $(OBJS) $(LIB) $(EXAMPLES) $(TESTS)

.PHONY: all clean
