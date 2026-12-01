#include <dlfcn.h>
#include <stdio.h>
#include <fcntl.h>
#include <unistd.h>
#include<strings.h>
typedef ssize_t (*read_t)(int, void *, size_t);
read_t read_f = NULL;
typedef ssize_t (*write_t)(int, const void *, size_t);
write_t write_f = NULL;
ssize_t read(int fd, void *buf, size_t count) {
  ssize_t ret = read_f(fd, buf, count);
  printf("read %ld bytes,the content is %s\n", ret, (char *)buf);
  return ret;
}
ssize_t write(int fd, const void *buf, size_t count) {
  printf("the content is %s\n", (const char *)buf);
  ssize_t ret = write_f(fd, buf, count);
  return ret;
}

void init_hook() {
  if (read_f == NULL)
    read_f = dlsym(RTLD_NEXT, "read");
  if (write_f == NULL)
    write_f = dlsym(RTLD_NEXT, "write");
}
int main(int argc, char *argv[]) {
  init_hook();
  int fd = open("a.txt", O_RDWR | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) {
      perror("open");
  }
  write(fd, "hello world", 11);
  lseek(fd, 0, SEEK_SET);
  char buffer[1024];
  bzero(buffer, sizeof(buffer));
  read(fd, buffer, sizeof(buffer));
  printf("read %s\n", buffer);
  return 0;
}