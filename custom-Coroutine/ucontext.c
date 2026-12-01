// io操作没有准备就绪,切换,yield
// io操作就绪，恢复运行，resume
// 将协程io操作，recv/send/read/write封装成hook
/*
recv(fd,buffer,length){
 struct pollfd fds[1]={0};
if(poll(fd,1,0)>0){
  recv(fd,buffer,length);
}else{
   epoll_wait(epfd,EPOLL_CTL_ADD,fd,&ev);
   swapcontext();
}
}
协程该如何定义
用户协程解决网络io处理的开源框架
struct coroutine{
    int fd;
    ucontext_t ctx;

}
*/

#include <stdio.h>
#include <ucontext.h>
static char stack[2][65536]; // 为两个协程准备好的栈
static ucontext_t ctx[2];    // 保存两个协程的上下文
static ucontext_t mainctx;   // 保存主协程的上下文
void myfunc(int id) {
  for (int i = 0; i < 5; i++) {
    printf("the coroutine %d is running\n", id);
    swapcontext(&ctx[id], &ctx[1 - id]);
  }
}
int main() {
  // 初始化两个协程的上下文
  for (int i = 0; i < 2; i++) {
    getcontext(&ctx[i]);
    ctx[i].uc_stack.ss_sp = stack[i];
    ctx[i].uc_stack.ss_size = sizeof(stack[i]);
    ctx[i].uc_link = &mainctx;
    makecontext(&ctx[i], (void (*)())myfunc, 1, i);
  }
  printf("main context\n");
  swapcontext(&mainctx, &ctx[0]);
  printf("main context\n");
  return 0;
}
