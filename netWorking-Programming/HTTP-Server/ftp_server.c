/*
 * 基于单线程 Reactor 的极简 FTP 服务器（被动模式 PASV）
 *   - 控制连接：行文本协议（USER / PASS / TYPE / PWD / CWD / PASV / LIST / RETR / QUIT ...）
 *   - 数据连接：PASV 时监听一个临时端口，LIST / RETR 时通过这条连接发送数据
 *   - 所有 fd（控制连接、PASV 监听、数据连接）都在同一个 epoll 里，不阻塞
 */
#include <arpa/inet.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define FTP_PORT 2121
#define FTP_ROOT "./ftp_root"
#define CONTROL_BUF 1024
#define REPLY_BUF 4096
#define MAX_EVENTS 64
#define IDLE_TIMEOUT 120 /* 秒 */

enum { FTP_KIND_CONTROL = 1, FTP_KIND_PASV = 2, FTP_KIND_DATA = 3 };
enum { TRANSFER_NONE = 0, TRANSFER_LIST, TRANSFER_RETR };

typedef struct ftp_conn {
  int fd;
  int kind;
  struct ftp_conn *session; /* PASV / DATA 连接指向所属的控制连接 */

  /* 以下字段只有控制连接使用 */
  char in_buf[CONTROL_BUF];
  int in_len;
  char out_buf[REPLY_BUF];
  int out_len;
  int out_sent;
  int login_state; /* 0=未登录 1=已发 USER 2=已登录 */
  int close_after_flush;
  char cwd[512];

  struct ftp_conn *pasv_conn; /* PASV 监听连接 */
  struct ftp_conn *data_conn; /* 已建立的数据连接 */

  int transfer_type;
  char *list_data; /* LIST 的目录列表内容 */
  size_t list_len;
  size_t list_offset;
  char *file_data; /* RETR 的 mmap 文件内容 */
  size_t file_size;
  size_t file_offset;
  char reply_after_transfer[128];

  time_t last_active;
  struct ftp_conn *prev;
  struct ftp_conn *next;
} ftp_conn_t;

static int g_epoll_fd = -1;
static ftp_conn_t *g_session_head = NULL;

/* ------------------ epoll / 基础工具 ------------------ */
static void set_nonblocking(int fd) {
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags == -1) return;
  fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static int epoll_add(int fd, uint32_t events, void *ptr) {
  struct epoll_event ev;
  bzero(&ev, sizeof(ev));
  ev.events = events;
  ev.data.ptr = ptr;
  return epoll_ctl(g_epoll_fd, EPOLL_CTL_ADD, fd, &ev);
}

static int epoll_mod(int fd, uint32_t events, void *ptr) {
  struct epoll_event ev;
  bzero(&ev, sizeof(ev));
  ev.events = events;
  ev.data.ptr = ptr;
  return epoll_ctl(g_epoll_fd, EPOLL_CTL_MOD, fd, &ev);
}

static void conn_list_add(ftp_conn_t *s) {
  s->prev = NULL;
  s->next = g_session_head;
  if (g_session_head) g_session_head->prev = s;
  g_session_head = s;
}

static void conn_list_remove(ftp_conn_t *s) {
  if (s->prev)
    s->prev->next = s->next;
  else if (g_session_head == s)
    g_session_head = s->next;
  if (s->next) s->next->prev = s->prev;
  s->prev = s->next = NULL;
}

/* 关闭并释放一个 fd 对应的连接对象（不处理它指向的 session） */
static void epoll_conn_close(ftp_conn_t *c) {
  if (!c) return;
  if (c->fd >= 0) {
    epoll_ctl(g_epoll_fd, EPOLL_CTL_DEL, c->fd, NULL);
    close(c->fd);
    c->fd = -1;
  }
  free(c);
}

static void free_transfer_buffers(ftp_conn_t *s) {
  free(s->list_data);
  s->list_data = NULL;
  s->list_len = 0;
  s->list_offset = 0;
  if (s->file_data) {
    munmap(s->file_data, s->file_size);
    s->file_data = NULL;
  }
  s->file_size = 0;
  s->file_offset = 0;
}

/* 释放整个控制会话：包括 PASV 监听、数据连接和传输缓冲 */
static void session_free(ftp_conn_t *s) {
  if (!s) return;
  if (s->pasv_conn) {
    epoll_conn_close(s->pasv_conn);
    s->pasv_conn = NULL;
  }
  if (s->data_conn) {
    epoll_conn_close(s->data_conn);
    s->data_conn = NULL;
  }
  free_transfer_buffers(s);
  conn_list_remove(s);
  epoll_conn_close(s);
}

/* ------------------ 路径处理 ------------------ */
/* 把 cwd 和 arg 拼起来并规范化（处理 "." 和 ".."），结果形如 "/a/b"；不允许逃出根目录 */
static int path_normalize(const char *cwd, const char *arg, char *out, size_t outsz) {
  char tmp[1024];
  int n;
  if (arg[0] == '/')
    n = snprintf(tmp, sizeof(tmp), "%s", arg);
  else
    n = snprintf(tmp, sizeof(tmp), "%s/%s", cwd, arg);
  if (n < 0 || (size_t)n >= sizeof(tmp)) return -1;

  char *parts[64];
  int nparts = 0;
  char *save = NULL;
  for (char *tok = strtok_r(tmp, "/", &save); tok; tok = strtok_r(NULL, "/", &save)) {
    if (strcmp(tok, ".") == 0) continue;
    if (strcmp(tok, "..") == 0) {
      if (nparts > 0) nparts--;
      continue;
    }
    if (nparts < 64) parts[nparts++] = tok;
  }

  if (nparts == 0) {
    if (outsz < 2) return -1;
    strcpy(out, "/");
    return 0;
  }
  size_t pos = 0;
  for (int i = 0; i < nparts; i++) {
    int w = snprintf(out + pos, outsz - pos, "/%s", parts[i]);
    if (w < 0 || (size_t)w >= outsz - pos) return -1;
    pos += (size_t)w;
  }
  return 0;
}

/* 虚拟路径 → 真实文件系统路径 */
static int resolve_fs(const char *vpath, char *out, size_t outsz) {
  int n = snprintf(out, outsz, "%s%s", FTP_ROOT, vpath);
  return (n < 0 || (size_t)n >= outsz) ? -1 : 0;
}

/* ------------------ 控制连接回复 ------------------ */
static void control_reply(ftp_conn_t *s, const char *fmt, ...) {
  if (s->out_len >= REPLY_BUF) return;
  va_list ap;
  va_start(ap, fmt);
  int len = vsnprintf(s->out_buf + s->out_len, (size_t)(REPLY_BUF - s->out_len), fmt, ap);
  va_end(ap);
  if (len < 0) return;
  if (s->out_len + len >= REPLY_BUF) len = REPLY_BUF - s->out_len - 1;
  s->out_len += len;
}

/* 尽量把 out_buf 发出去；返回 0 表示连接还活着，-1 表示应当释放 */
static int control_flush(ftp_conn_t *s) {
  while (s->out_sent < s->out_len) {
    ssize_t n = send(s->fd, s->out_buf + s->out_sent, (size_t)(s->out_len - s->out_sent), MSG_NOSIGNAL);
    if (n > 0) {
      s->out_sent += (int)n;
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      epoll_mod(s->fd, EPOLLIN | EPOLLOUT, s);
      return 0;
    }
    return -1;
  }
  s->out_len = 0;
  s->out_sent = 0;
  if (s->close_after_flush) return -1;
  epoll_mod(s->fd, EPOLLIN, s);
  return 0;
}

/* ------------------ 数据传输 ------------------ */
static void finish_transfer(ftp_conn_t *s, int ok) {
  if (s->data_conn) {
    epoll_conn_close(s->data_conn);
    s->data_conn = NULL;
  }
  free_transfer_buffers(s);
  s->transfer_type = TRANSFER_NONE;
  if (ok)
    control_reply(s, "%s", s->reply_after_transfer[0] ? s->reply_after_transfer : "226 Transfer complete.\r\n");
  else
    control_reply(s, "426 Connection closed; transfer aborted.\r\n");
}

/* 数据连接和传输任务都就绪时，开始监听数据 fd 可写 */
static void start_transfer_if_ready(ftp_conn_t *s) {
  if (s->transfer_type == TRANSFER_NONE || !s->data_conn) return;
  epoll_mod(s->data_conn->fd, EPOLLOUT, s->data_conn);
}

/* 数据连接可写：把目录列表或文件内容发完 */
static void data_write_callback(ftp_conn_t *d) {
  ftp_conn_t *s = d->session;
  if (!s || s->transfer_type == TRANSFER_NONE) return;

  char *buf;
  size_t total, *offset;
  if (s->transfer_type == TRANSFER_LIST) {
    buf = s->list_data;
    total = s->list_len;
    offset = &s->list_offset;
  } else {
    buf = s->file_data;
    total = s->file_size;
    offset = &s->file_offset;
  }

  while (*offset < total) {
    ssize_t n = send(d->fd, buf + *offset, total - *offset, MSG_NOSIGNAL);
    if (n > 0) {
      *offset += (size_t)n;
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
    finish_transfer(s, 0);
    if (control_flush(s) < 0) session_free(s);
    return;
  }
  finish_transfer(s, 1);
  if (control_flush(s) < 0) session_free(s);
}

/* 数据连接可读：正常情况客户端不会发数据，读到 0 说明对端提前关闭 */
static void data_read_callback(ftp_conn_t *d) {
  ftp_conn_t *s = d->session;
  char tmp[256];
  ssize_t n = recv(d->fd, tmp, sizeof(tmp), 0);
  if (n == 0 || (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
    finish_transfer(s, 0);
    if (control_flush(s) < 0) session_free(s);
  }
}

/* PASV 监听可读：客户端连上数据端口 */
static void pasv_accept_callback(ftp_conn_t *p) {
  ftp_conn_t *s = p->session;
  int data_fd = accept(p->fd, NULL, NULL);
  if (data_fd == -1) {
    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) return;
    return;
  }
  set_nonblocking(data_fd);

  /* PASV 监听是一次性的：接受一个连接后关闭监听 */
  if (s->pasv_conn == p) s->pasv_conn = NULL;
  epoll_conn_close(p);

  if (s->data_conn) { /* 理论上不会出现，保险起见 */
    epoll_conn_close(s->data_conn);
    s->data_conn = NULL;
  }
  ftp_conn_t *d = (ftp_conn_t *)calloc(1, sizeof(ftp_conn_t));
  if (!d) {
    close(data_fd);
    return;
  }
  d->fd = data_fd;
  d->kind = FTP_KIND_DATA;
  d->session = s;
  if (epoll_add(data_fd, EPOLLIN, d) == -1) {
    close(data_fd);
    free(d);
    return;
  }
  s->data_conn = d;
  printf("[ftp] data connection established (control fd=%d)\n", s->fd);
  start_transfer_if_ready(s); /* 如果 LIST / RETR 已经先到，马上开始发送 */
}

/* ------------------ 命令处理 ------------------ */
static void enter_pasv(ftp_conn_t *s) {
  if (s->pasv_conn) {
    epoll_conn_close(s->pasv_conn);
    s->pasv_conn = NULL;
  }
  if (s->data_conn) {
    epoll_conn_close(s->data_conn);
    s->data_conn = NULL;
  }
  if (s->transfer_type != TRANSFER_NONE) {
    free_transfer_buffers(s);
    s->transfer_type = TRANSFER_NONE;
  }

  int fd = socket(AF_INET, SOCK_STREAM, 0);
  if (fd == -1) {
    control_reply(s, "425 Can't open passive connection.\r\n");
    return;
  }
  int opt = 1;
  setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
  set_nonblocking(fd);

  struct sockaddr_in addr;
  bzero(&addr, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = 0; /* 让内核分配临时端口 */
  if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0 || listen(fd, 1) < 0) {
    close(fd);
    control_reply(s, "425 Can't open passive connection.\r\n");
    return;
  }

  struct sockaddr_in local;
  socklen_t len = sizeof(local);
  getsockname(fd, (struct sockaddr *)&local, &len);
  int port = ntohs(local.sin_port);

  /* 控制连接本端的 IP，回给客户端去连接 */
  struct sockaddr_in ctl;
  socklen_t clen = sizeof(ctl);
  getsockname(s->fd, (struct sockaddr *)&ctl, &clen);
  unsigned char *ip = (unsigned char *)&ctl.sin_addr.s_addr;

  ftp_conn_t *p = (ftp_conn_t *)calloc(1, sizeof(ftp_conn_t));
  if (!p) {
    close(fd);
    control_reply(s, "425 Can't open passive connection.\r\n");
    return;
  }
  p->fd = fd;
  p->kind = FTP_KIND_PASV;
  p->session = s;
  if (epoll_add(fd, EPOLLIN, p) == -1) {
    close(fd);
    free(p);
    control_reply(s, "425 Can't open passive connection.\r\n");
    return;
  }
  s->pasv_conn = p;
  control_reply(s, "227 Entering Passive Mode (%u,%u,%u,%u,%d,%d).\r\n", ip[0], ip[1], ip[2], ip[3],
                port >> 8, port & 0xFF);
}

/* 传输命令失败时，关闭已经建立的 PASV 监听 / 数据连接，让客户端的数据 socket 收到 EOF */
static void close_pending_data(ftp_conn_t *s) {
  if (s->data_conn) {
    epoll_conn_close(s->data_conn);
    s->data_conn = NULL;
  }
  if (s->pasv_conn) {
    epoll_conn_close(s->pasv_conn);
    s->pasv_conn = NULL;
  }
}

static void handle_list(ftp_conn_t *s, const char *arg, int names_only) {
  if (!s->pasv_conn && !s->data_conn) {
    control_reply(s, "425 Use PASV first.\r\n");
    return;
  }
  if (s->transfer_type != TRANSFER_NONE) {
    control_reply(s, "425 Another transfer is in progress.\r\n");
    return;
  }

  char vpath[512], fspath[768];
  if (path_normalize(s->cwd, arg[0] ? arg : ".", vpath, sizeof(vpath)) != 0 ||
      resolve_fs(vpath, fspath, sizeof(fspath)) != 0) {
    close_pending_data(s);
    control_reply(s, "550 Failed to list directory.\r\n");
    return;
  }
  DIR *dir = opendir(fspath);
  if (!dir) {
    close_pending_data(s);
    control_reply(s, "550 Failed to open directory.\r\n");
    return;
  }

  size_t cap = 4096, len = 0;
  char *buf = (char *)malloc(cap);
  if (!buf) {
    closedir(dir);
    close_pending_data(s);
    control_reply(s, "451 Local error.\r\n");
    return;
  }

  struct dirent *ent;
  while ((ent = readdir(dir)) != NULL) {
    if (strcmp(ent->d_name, ".") == 0 || strcmp(ent->d_name, "..") == 0) continue;
    char child[1024];
    int cn = snprintf(child, sizeof(child), "%s/%s", fspath, ent->d_name);
    if (cn < 0 || (size_t)cn >= sizeof(child)) continue;
    if (names_only) { /* NLST：只回文件名 */
      char name_line[512];
      int nl = snprintf(name_line, sizeof(name_line), "%s\r\n", ent->d_name);
      if (nl <= 0 || (size_t)nl >= sizeof(name_line)) continue;
      if (len + (size_t)nl + 1 > cap) {
        cap *= 2;
        char *nb = (char *)realloc(buf, cap);
        if (!nb) {
          free(buf);
          closedir(dir);
          close_pending_data(s);
          control_reply(s, "451 Local error.\r\n");
          return;
        }
        buf = nb;
      }
      memcpy(buf + len, name_line, (size_t)nl);
      len += (size_t)nl;
      continue;
    }

    struct stat st;
    if (stat(child, &st) != 0) continue;

    char perms[11] = "-rw-r--r--";
    if (S_ISDIR(st.st_mode)) perms[0] = 'd';
    char date[32] = "Jan 01 00:00";
    struct tm *tm = localtime(&st.st_mtime);
    if (tm) strftime(date, sizeof(date), "%b %d %H:%M", tm);

    char line[512];
    int n = snprintf(line, sizeof(line), "%s 1 ftp ftp %lld %s %s\r\n", perms,
                     (long long)st.st_size, date, ent->d_name);
    if (n <= 0 || (size_t)n >= sizeof(line)) continue;
    if (len + (size_t)n + 1 > cap) {
      cap *= 2;
      char *nb = (char *)realloc(buf, cap);
      if (!nb) {
        free(buf);
        closedir(dir);
        close_pending_data(s);
        control_reply(s, "451 Local error.\r\n");
        return;
      }
      buf = nb;
    }
    memcpy(buf + len, line, (size_t)n);
    len += (size_t)n;
  }
  closedir(dir);

  s->list_data = buf;
  s->list_len = len;
  s->list_offset = 0;
  s->transfer_type = TRANSFER_LIST;
  snprintf(s->reply_after_transfer, sizeof(s->reply_after_transfer), "226 Directory send OK.\r\n");
  control_reply(s, "150 Here comes the directory listing.\r\n");
  start_transfer_if_ready(s);
}

static void handle_retr(ftp_conn_t *s, const char *arg) {
  if (arg[0] == '\0') {
    close_pending_data(s);
    control_reply(s, "501 Missing file name.\r\n");
    return;
  }
  if (!s->pasv_conn && !s->data_conn) {
    control_reply(s, "425 Use PASV first.\r\n");
    return;
  }
  if (s->transfer_type != TRANSFER_NONE) {
    control_reply(s, "425 Another transfer is in progress.\r\n");
    return;
  }

  char vpath[512], fspath[768];
  if (path_normalize(s->cwd, arg, vpath, sizeof(vpath)) != 0 ||
      resolve_fs(vpath, fspath, sizeof(fspath)) != 0) {
    close_pending_data(s);
    control_reply(s, "550 Failed to open file.\r\n");
    return;
  }
  struct stat st;
  if (stat(fspath, &st) != 0 || !S_ISREG(st.st_mode)) {
    close_pending_data(s);
    control_reply(s, "550 Failed to open file.\r\n");
    return;
  }
  int fd = open(fspath, O_RDONLY);
  if (fd < 0) {
    close_pending_data(s);
    control_reply(s, "550 Failed to open file.\r\n");
    return;
  }
  char *addr = NULL;
  if (st.st_size > 0) {
    addr = (char *)mmap(NULL, (size_t)st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
    if (addr == MAP_FAILED) {
      close(fd);
      close_pending_data(s);
      control_reply(s, "451 Local error.\r\n");
      return;
    }
  }
  close(fd);

  s->file_data = addr;
  s->file_size = (size_t)st.st_size;
  s->file_offset = 0;
  s->transfer_type = TRANSFER_RETR;
  snprintf(s->reply_after_transfer, sizeof(s->reply_after_transfer), "226 Transfer complete.\r\n");
  control_reply(s, "150 Opening BINARY mode data connection for %s (%lld bytes).\r\n", arg,
                (long long)st.st_size);
  start_transfer_if_ready(s);
}

static void handle_command(ftp_conn_t *s, char *line) {
  char *arg = strchr(line, ' ');
  if (arg) {
    *arg++ = '\0';
    while (*arg == ' ') arg++;
  } else {
    arg = "";
  }

  /* 不要求登录的命令 */
  if (strcasecmp(line, "USER") == 0) {
    s->login_state = 1;
    control_reply(s, "331 Please specify the password.\r\n");
    return;
  }
  if (strcasecmp(line, "PASS") == 0) {
    s->login_state = 2;
    control_reply(s, "230 Login successful.\r\n");
    return;
  }
  if (strcasecmp(line, "QUIT") == 0) {
    s->close_after_flush = 1;
    control_reply(s, "221 Goodbye.\r\n");
    return;
  }
  if (strcasecmp(line, "SYST") == 0) {
    control_reply(s, "215 UNIX Type: L8\r\n");
    return;
  }
  if (strcasecmp(line, "FEAT") == 0) {
    control_reply(s, "211-Features:\r\n PASV\r\n UTF8\r\n211 End\r\n");
    return;
  }
  if (strcasecmp(line, "NOOP") == 0) {
    control_reply(s, "200 NOOP ok.\r\n");
    return;
  }

  if (s->login_state != 2) {
    control_reply(s, "530 Please login with USER and PASS.\r\n");
    return;
  }

  if (strcasecmp(line, "TYPE") == 0) {
    control_reply(s, "200 Switching to %s mode.\r\n", (arg[0] == 'I' || arg[0] == 'i') ? "Binary" : "ASCII");
  } else if (strcasecmp(line, "PWD") == 0 || strcasecmp(line, "XPWD") == 0) {
    control_reply(s, "257 \"%s\" is the current directory.\r\n", s->cwd);
  } else if (strcasecmp(line, "CWD") == 0 || strcasecmp(line, "XCWD") == 0) {
    char vpath[512], fspath[768];
    struct stat st;
    if (path_normalize(s->cwd, arg[0] ? arg : "/", vpath, sizeof(vpath)) != 0 ||
        resolve_fs(vpath, fspath, sizeof(fspath)) != 0 || stat(fspath, &st) != 0 ||
        !S_ISDIR(st.st_mode)) {
      control_reply(s, "550 Failed to change directory.\r\n");
      return;
    }
    snprintf(s->cwd, sizeof(s->cwd), "%s", vpath);
    control_reply(s, "250 Directory successfully changed.\r\n");
  } else if (strcasecmp(line, "PASV") == 0) {
    enter_pasv(s);
  } else if (strcasecmp(line, "LIST") == 0) {
    handle_list(s, arg, 0);
  } else if (strcasecmp(line, "NLST") == 0) {
    handle_list(s, arg, 1);
  } else if (strcasecmp(line, "RETR") == 0) {
    handle_retr(s, arg);
  } else {
    control_reply(s, "502 Command not implemented.\r\n");
  }
}

/* ------------------ 回调函数 ------------------ */
static void control_read_callback(ftp_conn_t *s) {
  s->last_active = time(NULL);
  if (s->in_len >= CONTROL_BUF) {
    session_free(s);
    return;
  }

  ssize_t n;
  do {
    n = recv(s->fd, s->in_buf + s->in_len, (size_t)(CONTROL_BUF - s->in_len), 0);
  } while (n < 0 && errno == EINTR);
  if (n == 0) {
    session_free(s);
    return;
  }
  if (n < 0) {
    if (errno == EAGAIN || errno == EWOULDBLOCK) return;
    session_free(s);
    return;
  }
  s->in_len += (int)n;

  /* 按行取命令（FTP 命令以 \r\n 结尾） */
  while (!s->close_after_flush) {
    char *nl = (char *)memchr(s->in_buf, '\n', (size_t)s->in_len);
    if (!nl) break;
    int line_len = (int)(nl - s->in_buf);
    char line[512];
    int copy = line_len < (int)sizeof(line) - 1 ? line_len : (int)sizeof(line) - 1;
    memcpy(line, s->in_buf, (size_t)copy);
    line[copy] = '\0';
    if (copy > 0 && line[copy - 1] == '\r') line[copy - 1] = '\0';
    int consume = line_len + 1;
    memmove(s->in_buf, s->in_buf + consume, (size_t)(s->in_len - consume));
    s->in_len -= consume;

    handle_command(s, line);
  }

  if (control_flush(s) < 0) session_free(s);
}

static void control_write_callback(ftp_conn_t *s) {
  s->last_active = time(NULL);
  if (control_flush(s) < 0) session_free(s);
}

static void accept_callback(int fd, ftp_conn_t *listen_conn) {
  (void)listen_conn;
  while (1) {
    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);
    int client_fd = accept(fd, (struct sockaddr *)&client_addr, &client_len);
    if (client_fd == -1) {
      if (errno == EAGAIN || errno == EWOULDBLOCK) break;
      if (errno == EINTR) continue;
      perror("accept");
      break;
    }
    set_nonblocking(client_fd);

    ftp_conn_t *s = (ftp_conn_t *)calloc(1, sizeof(ftp_conn_t));
    if (!s) {
      close(client_fd);
      continue;
    }
    s->fd = client_fd;
    s->kind = FTP_KIND_CONTROL;
    s->last_active = time(NULL);
    snprintf(s->cwd, sizeof(s->cwd), "/");
    conn_list_add(s);
    if (epoll_add(client_fd, EPOLLIN, s) == -1) {
      perror("epoll_add");
      session_free(s);
      continue;
    }
    printf("[ftp] control connection fd=%d from %s:%d\n", client_fd, inet_ntoa(client_addr.sin_addr),
           ntohs(client_addr.sin_port));
    control_reply(s, "220 Mini FTP server ready.\r\n");
    if (control_flush(s) < 0) session_free(s);
  }
}

static void close_idle_sessions(void) {
  time_t now = time(NULL);
  ftp_conn_t *s = g_session_head;
  while (s) {
    ftp_conn_t *next = s->next;
    if (now - s->last_active > IDLE_TIMEOUT) {
      printf("[ftp] close idle control connection fd=%d\n", s->fd);
      session_free(s);
    }
    s = next;
  }
}

/* ------------------ Main ------------------ */
int main(void) {
  signal(SIGPIPE, SIG_IGN);

  g_epoll_fd = epoll_create1(0);
  if (g_epoll_fd == -1) {
    perror("epoll_create1");
    return 1;
  }

  int server_fd = socket(AF_INET, SOCK_STREAM, 0);
  if (server_fd == -1) {
    perror("socket");
    return 1;
  }
  int opt = 1;
  setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
  set_nonblocking(server_fd);

  struct sockaddr_in addr;
  bzero(&addr, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons(FTP_PORT);
  if (bind(server_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    perror("bind");
    return 1;
  }
  if (listen(server_fd, SOMAXCONN) < 0) {
    perror("listen");
    return 1;
  }

  ftp_conn_t *listen_conn = (ftp_conn_t *)calloc(1, sizeof(ftp_conn_t));
  if (!listen_conn) {
    perror("calloc");
    return 1;
  }
  listen_conn->fd = server_fd;
  listen_conn->kind = FTP_KIND_CONTROL;
  listen_conn->session = listen_conn; /* 标记为监听对象，释放时跳过 */
  if (epoll_add(server_fd, EPOLLIN, listen_conn) == -1) {
    perror("epoll_add");
    return 1;
  }

  printf("Mini FTP server (Single Reactor, PASV) running on port %d\n", FTP_PORT);
  printf("Root: %s\n", FTP_ROOT);

  struct epoll_event events[MAX_EVENTS];
  while (1) {
    int n = epoll_wait(g_epoll_fd, events, MAX_EVENTS, 1000);
    if (n < 0) {
      if (errno == EINTR) continue;
      perror("epoll_wait");
      break;
    }
    for (int i = 0; i < n; i++) {
      ftp_conn_t *c = (ftp_conn_t *)events[i].data.ptr;
      uint32_t ev = events[i].events;

      if (c == c->session) { /* 监听连接 */
        if (ev & EPOLLIN) accept_callback(c->fd, c);
        continue;
      }

      if (c->kind == FTP_KIND_CONTROL) {
        if (ev & EPOLLIN) {
          control_read_callback(c);
        } else if (ev & EPOLLOUT) {
          control_write_callback(c);
        } else if (ev & (EPOLLERR | EPOLLHUP)) {
          session_free(c);
        }
      } else if (c->kind == FTP_KIND_PASV) {
        if (ev & EPOLLIN) {
          pasv_accept_callback(c);
        } else if (ev & (EPOLLERR | EPOLLHUP)) {
          ftp_conn_t *s = c->session;
          if (s && s->pasv_conn == c) s->pasv_conn = NULL;
          epoll_conn_close(c);
        }
      } else { /* FTP_KIND_DATA */
        if (ev & EPOLLOUT) {
          data_write_callback(c);
        } else if (ev & EPOLLIN) {
          data_read_callback(c);
        } else if (ev & (EPOLLERR | EPOLLHUP)) {
          ftp_conn_t *s = c->session;
          if (s) {
            finish_transfer(s, 0);
            if (control_flush(s) < 0) session_free(s);
          }
        }
      }
    }
    close_idle_sessions();
  }

  close(server_fd);
  close(g_epoll_fd);
  return 0;
}
