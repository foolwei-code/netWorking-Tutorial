/*
 * 单线程单 Reactor 实现的 HTTP 服务器
 *   - Reactor：一个线程 + 一个 epoll，在 EPOLLIN / EPOLLOUT 之间切换
 *   - FSM   ：请求行 → 请求头 → 请求体（见 process_read）
 *   - 静态文件：mmap + writev 发送；支持 Keep-Alive、空闲超时
 * 参考游双《Linux高性能服务器编程》的思路，并修正了原实现中的若干问题
 */
#include <arpa/inet.h>
#include <ctype.h>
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
#include <sys/uio.h>
#include <time.h>
#include <unistd.h>

#define SERVER_PORT 8080
#define READ_BUF_SIZE 8192
#define WRITE_BUF_SIZE 2048
#define MAX_EVENTS 1024
#define MAX_BODY_SIZE 4096
#define MAX_PATH_LEN 512
#define WEB_ROOT "./www"
#define IDLE_TIMEOUT 30 /* 秒：长连接空闲超过该值就关闭 */

/* ------------------ 状态机与结果码 ------------------ */
/* 主状态机：当前在解析请求的哪一部分 */
typedef enum CHECK_STATE {
  CHECK_STATE_REQUESTLINE = 0, /* 请求行 */
  CHECK_STATE_HEADER,          /* 请求头 */
  CHECK_STATE_CONTENT          /* 请求体 */
} CHECK_STATE;

/* 行读取状态 */
typedef enum LINE_STATUS { LINE_OK = 0, LINE_BAD, LINE_OPEN } LINE_STATUS;

/* 请求处理结果 */
typedef enum HTTP_CODE {
  NO_REQUEST = 0,        /* 数据不完整，继续读 */
  FULL_REQUEST,          /* 收到一个完整请求 */
  FILE_REQUEST,          /* 静态文件已就绪（mmap 完成） */
  ECHO_REQUEST,          /* POST /echo，回显请求体 */
  BAD_REQUEST,           /* 400 */
  FORBIDDEN_REQUEST,     /* 403 */
  NO_RESOURCE,           /* 404 */
  METHOD_NOT_ALLOWED,    /* 405 */
  PAYLOAD_TOO_LARGE,     /* 413 */
  HEADER_TOO_LARGE,      /* 431 */
  INTERNAL_ERROR,        /* 500 */
  NOT_IMPLEMENTED,       /* 501 */
  VERSION_NOT_SUPPORTED  /* 505 */
} HTTP_CODE;

struct http_conn;
typedef void (*handler_t)(int, struct http_conn *);

typedef struct http_conn {
  int fd;
  int is_listening;

  /* 读缓冲区与解析游标 */
  char read_buf[READ_BUF_SIZE];
  int read_idx;    /* read_buf 中已有数据的末尾 */
  int checked_idx; /* 当前正在分析的字符位置 */
  int start_line;  /* 当前行在 read_buf 中的起点 */

  /* 写缓冲区与聚集写 */
  char write_buf[WRITE_BUF_SIZE];
  int write_idx;
  int bytes_to_send;
  int bytes_have_send;
  struct iovec iv[2]; /* iv[0] = 响应头，iv[1] = 响应体（文件或请求体） */
  int iv_count;

  /* 解析结果 */
  char *method;
  char *url;
  char *version;
  int http_minor; /* 0 = HTTP/1.0，1 = HTTP/1.1 */
  int content_length;
  int has_host;
  int keep_alive;
  int body_offset; /* 请求体在 read_buf 中的起点 */
  int request_len; /* 本次请求在 read_buf 中占用的字节数 */

  CHECK_STATE check_state;
  handler_t read_cb;
  handler_t write_cb;

  /* 目标文件 */
  char real_file[MAX_PATH_LEN];
  struct stat file_stat;
  char *file_address;
  size_t file_size;

  /* 空闲超时 */
  time_t last_active;
  struct http_conn *prev;
  struct http_conn *next;
} http_conn_t;

static int g_epoll_fd = -1;
static const char *g_doc_root = WEB_ROOT;
static http_conn_t *g_conn_head = NULL; /* 所有客户端连接，用于空闲超时扫描 */

/* 错误响应正文 */
static const char *error_400_body =
    "<html><head><title>400 Bad Request</title></head><body><h1>400 Bad "
    "Request</h1><p>Your request has bad syntax or is inherently impossible "
    "to satisfy.</p></body></html>\n";
static const char *error_403_body =
    "<html><head><title>403 Forbidden</title></head><body><h1>403 "
    "Forbidden</h1><p>You do not have permission to get this "
    "resource.</p></body></html>\n";
static const char *error_404_body =
    "<html><head><title>404 Not Found</title></head><body><h1>404 Not "
    "Found</h1><p>The requested file was not found on this "
    "server.</p></body></html>\n";
static const char *error_405_body =
    "<html><head><title>405 Method Not Allowed</title></head><body><h1>405 "
    "Method Not Allowed</h1><p>This resource only supports GET / HEAD, or "
    "POST /echo.</p></body></html>\n";
static const char *error_413_body =
    "<html><head><title>413 Payload Too Large</title></head><body><h1>413 "
    "Payload Too Large</h1><p>Request body is larger than the server "
    "limit.</p></body></html>\n";
static const char *error_431_body =
    "<html><head><title>431 Request Header Fields Too Large</title></head>"
    "<body><h1>431 Request Header Fields Too Large</h1><p>Request header "
    "does not fit into the read buffer.</p></body></html>\n";
static const char *error_500_body =
    "<html><head><title>500 Internal Server Error</title></head><body><h1>500 "
    "Internal Server Error</h1><p>There was an unusual problem serving the "
    "requested file.</p></body></html>\n";
static const char *error_501_body =
    "<html><head><title>501 Not Implemented</title></head><body><h1>501 Not "
    "Implemented</h1><p>This feature is not implemented by this "
    "server.</p></body></html>\n";
static const char *error_505_body =
    "<html><head><title>505 HTTP Version Not Supported</title></head><body>"
    "<h1>505 HTTP Version Not Supported</h1><p>Only HTTP/1.0 and HTTP/1.1 "
    "are supported.</p></body></html>\n";

/* ------------------ 基础工具函数 ------------------ */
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

static void conn_list_add(http_conn_t *conn) {
  conn->prev = NULL;
  conn->next = g_conn_head;
  if (g_conn_head) g_conn_head->prev = conn;
  g_conn_head = conn;
}

static void conn_list_remove(http_conn_t *conn) {
  if (conn->prev)
    conn->prev->next = conn->next;
  else if (g_conn_head == conn)
    g_conn_head = conn->next;
  if (conn->next) conn->next->prev = conn->prev;
  conn->prev = conn->next = NULL;
}

static http_conn_t *conn_new(int fd) {
  http_conn_t *conn = (http_conn_t *)calloc(1, sizeof(http_conn_t));
  if (!conn) return NULL;
  conn->fd = fd;
  conn->keep_alive = 1;
  conn->last_active = time(NULL);
  return conn;
}

static void conn_free(http_conn_t *conn) {
  if (!conn) return;
  if (conn->is_listening) { /* 监听连接不关闭 fd，只在退出时释放 */
    free(conn);
    return;
  }
  conn_list_remove(conn);
  if (conn->file_address) {
    munmap(conn->file_address, conn->file_size);
    conn->file_address = NULL;
    conn->file_size = 0;
  }
  if (conn->fd >= 0) {
    epoll_ctl(g_epoll_fd, EPOLL_CTL_DEL, conn->fd, NULL);
    close(conn->fd);
    conn->fd = -1;
  }
  free(conn);
}

/* ------------------ FSM 解析 HTTP 请求 ------------------ */

/* 从 read_buf 的 checked_idx 处取出一行，成功时把行尾的 \r\n 替换成两个 '\0' */
static LINE_STATUS parse_line(http_conn_t *conn) {
  char ch;
  for (; conn->checked_idx < conn->read_idx; ++conn->checked_idx) {
    ch = conn->read_buf[conn->checked_idx];
    if (ch == '\r') {
      if (conn->checked_idx + 1 == conn->read_idx) return LINE_OPEN; /* 只收到 \r，等 \n */
      if (conn->read_buf[conn->checked_idx + 1] == '\n') {
        conn->read_buf[conn->checked_idx++] = '\0';
        conn->read_buf[conn->checked_idx++] = '\0';
        return LINE_OK;
      }
      return LINE_BAD; /* 单独的 \r，不合法 */
    } else if (ch == '\n') {
      if (conn->checked_idx > 0 && conn->read_buf[conn->checked_idx - 1] == '\r') {
        conn->read_buf[conn->checked_idx - 1] = '\0';
        conn->read_buf[conn->checked_idx++] = '\0';
        return LINE_OK;
      }
      return LINE_BAD; /* 单独的 \n，不合法 */
    }
  }
  return LINE_OPEN; /* 还没收到行尾 */
}

/* 把 URL 中的 %XX 原地解码；遇到非法转义或 %00 返回 -1 */
static int url_decode(char *s) {
  char *r = s, *w = s;
  while (*r) {
    if (*r == '%') {
      if (!isxdigit((unsigned char)r[1]) || !isxdigit((unsigned char)r[2])) return -1;
      int hi = isdigit((unsigned char)r[1]) ? r[1] - '0' : (tolower((unsigned char)r[1]) - 'a' + 10);
      int lo = isdigit((unsigned char)r[2]) ? r[2] - '0' : (tolower((unsigned char)r[2]) - 'a' + 10);
      char c = (char)((hi << 4) | lo);
      if (c == '\0') return -1;
      *w++ = c;
      r += 3;
    } else {
      *w++ = *r++;
    }
  }
  *w = '\0';
  return 0;
}

/* 路径中是否含有 ".." 段（解码之后判断，防止 /../etc/passwd 之类的穿越） */
static int has_dotdot_segment(const char *url) {
  const char *p = url;
  while ((p = strstr(p, "..")) != NULL) {
    int start_ok = (p == url || p[-1] == '/');
    int end_ok = (p[2] == '\0' || p[2] == '/');
    if (start_ok && end_ok) return 1;
    p += 2;
  }
  return 0;
}

/* 解析请求行：METHOD SP URL SP VERSION CRLF */
static HTTP_CODE parse_request_line(http_conn_t *conn, char *text) {
  char *p = text;

  /* 方法 */
  while (*p && *p != ' ' && *p != '\t') p++;
  if (*p == '\0') return BAD_REQUEST;
  *p++ = '\0';
  conn->method = text;

  /* URL */
  while (*p == ' ' || *p == '\t') p++;
  if (*p == '\0') return BAD_REQUEST;
  conn->url = p;
  while (*p && *p != ' ' && *p != '\t') p++;
  if (*p == '\0') return BAD_REQUEST; /* 缺少版本号 */
  *p++ = '\0';

  /* 版本 */
  while (*p == ' ' || *p == '\t') p++;
  if (*p == '\0') return BAD_REQUEST;
  if (strpbrk(p, " \t") != NULL) return BAD_REQUEST; /* 版本号后面还有多余字段 */
  conn->version = p;

  if (strcasecmp(conn->method, "GET") != 0 && strcasecmp(conn->method, "HEAD") != 0 &&
      strcasecmp(conn->method, "POST") != 0) {
    return METHOD_NOT_ALLOWED;
  }

  if (strcasecmp(conn->version, "HTTP/1.1") == 0) {
    conn->http_minor = 1;
  } else if (strcasecmp(conn->version, "HTTP/1.0") == 0) {
    conn->http_minor = 0;
  } else {
    return VERSION_NOT_SUPPORTED;
  }
  /* HTTP/1.1 默认长连接，HTTP/1.0 默认短连接，后面的 Connection 头可以覆盖 */
  conn->keep_alive = (conn->http_minor == 1);

  /* 绝对 URI（代理风格）：http://host/path → 只保留路径 */
  if (strncasecmp(conn->url, "http://", 7) == 0) {
    char *slash = strchr(conn->url + 7, '/');
    conn->url = slash ? slash : "/";
  }
  if (conn->url[0] != '/') return BAD_REQUEST;

  /* 去掉查询串（? 及其后面的内容） */
  char *query = strchr(conn->url, '?');
  if (query) *query = '\0';

  /* 百分号解码；解码后可能产生新的 '..' 或 '/'，所以解码后由 do_request 统一检查 */
  if (url_decode(conn->url) != 0) return BAD_REQUEST;

  conn->check_state = CHECK_STATE_HEADER;
  return NO_REQUEST;
}

/* 解析一行请求头；空行表示头部结束 */
static HTTP_CODE parse_headers(http_conn_t *conn, char *text) {
  if (text[0] == '\0') { /* 空行：头部结束 */
    if (conn->http_minor == 1 && !conn->has_host) return BAD_REQUEST; /* 1.1 必须有 Host */
    if (conn->content_length > 0) {
      if (conn->content_length > MAX_BODY_SIZE) return PAYLOAD_TOO_LARGE;
      conn->body_offset = conn->checked_idx; /* 请求体从这里开始 */
      conn->check_state = CHECK_STATE_CONTENT;
      return NO_REQUEST;
    }
    conn->request_len = conn->checked_idx;
    return FULL_REQUEST;
  }

  if (strncasecmp(text, "Connection:", 11) == 0) {
    char *value = text + 11;
    value += strspn(value, " \t");
    if (strncasecmp(value, "keep-alive", 10) == 0)
      conn->keep_alive = 1;
    else if (strncasecmp(value, "close", 5) == 0)
      conn->keep_alive = 0;
  } else if (strncasecmp(text, "Content-Length:", 15) == 0) {
    char *value = text + 15;
    value += strspn(value, " \t");
    char *end = NULL;
    long len = strtol(value, &end, 10);
    if (end == value || len < 0 || len > 100000000L) return BAD_REQUEST;
    while (*end == ' ' || *end == '\t') end++;
    if (*end != '\0') return BAD_REQUEST; /* 长度后面不能有别的字符 */
    conn->content_length = (int)len;
  } else if (strncasecmp(text, "Host:", 5) == 0) {
    conn->has_host = 1;
  } else if (strncasecmp(text, "Transfer-Encoding:", 18) == 0) {
    return NOT_IMPLEMENTED; /* 暂不支持 chunked 请求体 */
  }
  return NO_REQUEST;
}

/* 请求体：只要凑够 Content-Length 字节就算完整 */
static HTTP_CODE parse_content(http_conn_t *conn) {
  if (conn->read_idx - conn->body_offset >= conn->content_length) {
    conn->request_len = conn->body_offset + conn->content_length;
    return FULL_REQUEST;
  }
  return NO_REQUEST;
}

/* FSM 主循环：反复取行，按 check_state 分发；返回 NO_REQUEST 表示还要继续读 */
static HTTP_CODE process_read(http_conn_t *conn) {
  while (1) {
    if (conn->check_state == CHECK_STATE_CONTENT) {
      /* 请求体可能是二进制，不能按行解析，只按长度判断 */
      return parse_content(conn);
    }

    LINE_STATUS line_status = parse_line(conn);
    if (line_status == LINE_BAD) return BAD_REQUEST;
    if (line_status == LINE_OPEN) return NO_REQUEST; /* 这一行还没收全 */

    char *text = &conn->read_buf[conn->start_line];
    conn->start_line = conn->checked_idx;

    HTTP_CODE ret = NO_REQUEST;
    switch (conn->check_state) {
      case CHECK_STATE_REQUESTLINE:
        ret = parse_request_line(conn, text);
        if (ret != NO_REQUEST) return ret;
        break;
      case CHECK_STATE_HEADER:
        ret = parse_headers(conn, text);
        if (ret != NO_REQUEST) return ret;
        break;
      default:
        return BAD_REQUEST;
    }
  }
}

/* ------------------ 资源定位与响应组装 ------------------ */
static const char *mime_type(const char *path) {
  const char *ext = strrchr(path, '.');
  if (!ext) return "application/octet-stream";
  if (strcasecmp(ext, ".html") == 0 || strcasecmp(ext, ".htm") == 0)
    return "text/html; charset=utf-8";
  if (strcasecmp(ext, ".css") == 0) return "text/css; charset=utf-8";
  if (strcasecmp(ext, ".js") == 0) return "application/javascript; charset=utf-8";
  if (strcasecmp(ext, ".json") == 0) return "application/json; charset=utf-8";
  if (strcasecmp(ext, ".txt") == 0) return "text/plain; charset=utf-8";
  if (strcasecmp(ext, ".png") == 0) return "image/png";
  if (strcasecmp(ext, ".jpg") == 0 || strcasecmp(ext, ".jpeg") == 0) return "image/jpeg";
  if (strcasecmp(ext, ".gif") == 0) return "image/gif";
  if (strcasecmp(ext, ".svg") == 0) return "image/svg+xml";
  if (strcasecmp(ext, ".ico") == 0) return "image/x-icon";
  return "application/octet-stream";
}

/* 根据解析结果打开文件并 mmap；返回 FILE_REQUEST / NO_RESOURCE / FORBIDDEN_REQUEST 等 */
static HTTP_CODE do_request(http_conn_t *conn) {
  if (strcasecmp(conn->method, "POST") == 0) {
    if (strcmp(conn->url, "/echo") == 0) return ECHO_REQUEST;
    return METHOD_NOT_ALLOWED;
  }

  /* GET / HEAD：静态文件 */
  if (has_dotdot_segment(conn->url)) return FORBIDDEN_REQUEST;

  int n;
  size_t ulen = strlen(conn->url);
  if (conn->url[ulen - 1] == '/') { /* 目录请求：追加 index.html */
    n = snprintf(conn->real_file, sizeof(conn->real_file), "%s%sindex.html", g_doc_root, conn->url);
  } else {
    n = snprintf(conn->real_file, sizeof(conn->real_file), "%s%s", g_doc_root, conn->url);
  }
  if (n < 0 || (size_t)n >= sizeof(conn->real_file)) return BAD_REQUEST;

  if (stat(conn->real_file, &conn->file_stat) < 0) return NO_RESOURCE;
  if (!S_ISREG(conn->file_stat.st_mode)) return FORBIDDEN_REQUEST;
  if (access(conn->real_file, R_OK) != 0) return FORBIDDEN_REQUEST;

  conn->file_size = (size_t)conn->file_stat.st_size;
  conn->file_address = NULL;

  /* HEAD 只要响应头，不需要映射文件内容 */
  if (strcasecmp(conn->method, "HEAD") == 0 || conn->file_size == 0) return FILE_REQUEST;

  int fd = open(conn->real_file, O_RDONLY);
  if (fd < 0) return INTERNAL_ERROR;
  void *addr = mmap(NULL, conn->file_size, PROT_READ, MAP_PRIVATE, fd, 0);
  close(fd);
  if (addr == MAP_FAILED) return INTERNAL_ERROR;
  conn->file_address = (char *)addr;
  return FILE_REQUEST;
}

/* 往 write_buf 追加格式化内容；放不下返回 -1（当前响应都很短，正常不会触发） */
static int add_response(http_conn_t *conn, const char *format, ...) {
  if (conn->write_idx >= WRITE_BUF_SIZE) return -1;
  va_list arg_list;
  va_start(arg_list, format);
  int len = vsnprintf(conn->write_buf + conn->write_idx, (size_t)(WRITE_BUF_SIZE - conn->write_idx),
                      format, arg_list);
  va_end(arg_list);
  if (len < 0 || conn->write_idx + len >= WRITE_BUF_SIZE) return -1;
  conn->write_idx += len;
  return 0;
}

/* 组装错误响应：单块 iovec，写完即可关闭或复用连接 */
static void build_error_response(http_conn_t *conn, int status, const char *title, const char *body) {
  size_t len = strlen(body);
  add_response(conn, "HTTP/1.1 %d %s\r\n", status, title);
  add_response(conn, "Server: myhttp/1.0\r\n");
  add_response(conn, "Content-Type: text/html; charset=utf-8\r\n");
  add_response(conn, "Content-Length: %zu\r\n", len);
  add_response(conn, "Connection: %s\r\n", conn->keep_alive ? "keep-alive" : "close");
  add_response(conn, "\r\n");
  add_response(conn, "%s", body);

  conn->iv[0].iov_base = conn->write_buf;
  conn->iv[0].iov_len = (size_t)conn->write_idx;
  conn->iv[1].iov_base = NULL;
  conn->iv[1].iov_len = 0;
  conn->iv_count = 1;
  conn->bytes_to_send = conn->write_idx;
  conn->bytes_have_send = 0;
}

/* 根据结果码组装响应；FILE_REQUEST / ECHO_REQUEST 用两块 iovec 做聚集写 */
static void process_write(http_conn_t *conn, HTTP_CODE ret) {
  conn->write_idx = 0;
  conn->bytes_to_send = 0;
  conn->bytes_have_send = 0;
  conn->iv_count = 0;

  switch (ret) {
    case FILE_REQUEST: {
      int is_head = (strcasecmp(conn->method, "HEAD") == 0);
      add_response(conn, "HTTP/1.1 200 OK\r\n");
      add_response(conn, "Server: myhttp/1.0\r\n");
      add_response(conn, "Content-Type: %s\r\n", mime_type(conn->real_file));
      add_response(conn, "Content-Length: %zu\r\n", conn->file_size);
      add_response(conn, "Connection: %s\r\n", conn->keep_alive ? "keep-alive" : "close");
      add_response(conn, "\r\n");

      conn->iv[0].iov_base = conn->write_buf;
      conn->iv[0].iov_len = (size_t)conn->write_idx;
      conn->iv[1].iov_base = NULL;
      conn->iv[1].iov_len = 0;
      conn->iv_count = 1;
      conn->bytes_to_send = conn->write_idx;
      if (!is_head && conn->file_size > 0) {
        conn->iv[1].iov_base = conn->file_address;
        conn->iv[1].iov_len = conn->file_size;
        conn->iv_count = 2;
        conn->bytes_to_send += (int)conn->file_size;
      }
      break;
    }
    case ECHO_REQUEST: {
      add_response(conn, "HTTP/1.1 200 OK\r\n");
      add_response(conn, "Server: myhttp/1.0\r\n");
      add_response(conn, "Content-Type: text/plain; charset=utf-8\r\n");
      add_response(conn, "Content-Length: %d\r\n", conn->content_length);
      add_response(conn, "Connection: %s\r\n", conn->keep_alive ? "keep-alive" : "close");
      add_response(conn, "\r\n");

      conn->iv[0].iov_base = conn->write_buf;
      conn->iv[0].iov_len = (size_t)conn->write_idx;
      conn->iv[1].iov_base = NULL;
      conn->iv[1].iov_len = 0;
      conn->iv_count = 1;
      conn->bytes_to_send = conn->write_idx;
      if (conn->content_length > 0) { /* 请求体还躺在 read_buf 里，直接指过去 */
        conn->iv[1].iov_base = conn->read_buf + conn->body_offset;
        conn->iv[1].iov_len = (size_t)conn->content_length;
        conn->iv_count = 2;
        conn->bytes_to_send += conn->content_length;
      }
      break;
    }
    case BAD_REQUEST:
      build_error_response(conn, 400, "Bad Request", error_400_body);
      break;
    case FORBIDDEN_REQUEST:
      build_error_response(conn, 403, "Forbidden", error_403_body);
      break;
    case NO_RESOURCE:
      build_error_response(conn, 404, "Not Found", error_404_body);
      break;
    case METHOD_NOT_ALLOWED:
      build_error_response(conn, 405, "Method Not Allowed", error_405_body);
      break;
    case PAYLOAD_TOO_LARGE:
      build_error_response(conn, 413, "Payload Too Large", error_413_body);
      break;
    case HEADER_TOO_LARGE:
      build_error_response(conn, 431, "Request Header Fields Too Large", error_431_body);
      break;
    case NOT_IMPLEMENTED:
      build_error_response(conn, 501, "Not Implemented", error_501_body);
      break;
    case VERSION_NOT_SUPPORTED:
      build_error_response(conn, 505, "HTTP Version Not Supported", error_505_body);
      break;
    case INTERNAL_ERROR:
    default:
      build_error_response(conn, 500, "Internal Server Error", error_500_body);
      break;
  }
}

/* ------------------ 请求处理主流程 ------------------ */

/* 解析并生成响应：要么继续等数据，要么把写缓冲准备好并切到 EPOLLOUT */
static void process_request(http_conn_t *conn) {
  HTTP_CODE ret = process_read(conn);

  if (ret == NO_REQUEST) {
    if (conn->read_idx >= READ_BUF_SIZE) {
      /* 缓冲区都塞满了还没解析出完整请求：头部太大 */
      conn->keep_alive = 0;
      process_write(conn, HEADER_TOO_LARGE);
      epoll_mod(conn->fd, EPOLLOUT, conn);
    }
    return; /* 数据不完整，继续等 EPOLLIN */
  }

  if (ret == FULL_REQUEST) ret = do_request(conn);

  if (ret == BAD_REQUEST || ret == HEADER_TOO_LARGE || ret == PAYLOAD_TOO_LARGE ||
      ret == VERSION_NOT_SUPPORTED || ret == NOT_IMPLEMENTED || ret == INTERNAL_ERROR) {
    conn->keep_alive = 0; /* 报文边界已经不可靠（或服务端异常）：回完就关 */
  }

  process_write(conn, ret);
  epoll_mod(conn->fd, EPOLLOUT, conn); /* 切到可写，等 write_callback 发送 */
}

/* 响应发完后的收尾：关闭连接，或者重置状态复用长连接 */
static void finish_response(http_conn_t *conn) {
  int keep = conn->keep_alive;

  if (conn->file_address) {
    munmap(conn->file_address, conn->file_size);
    conn->file_address = NULL;
    conn->file_size = 0;
  }
  if (!keep) {
    conn_free(conn);
    return;
  }

  /* 长连接：read_buf 里可能还留着客户端「捎带」发来的下一个请求（流水线） */
  int consumed = conn->request_len;
  int leftover = conn->read_idx - consumed;
  if (consumed < 0 || consumed > conn->read_idx) {
    consumed = conn->read_idx;
    leftover = 0;
  }
  if (leftover > 0) memmove(conn->read_buf, conn->read_buf + consumed, (size_t)leftover);

  conn->read_idx = leftover > 0 ? leftover : 0;
  conn->checked_idx = 0;
  conn->start_line = 0;
  conn->write_idx = 0;
  conn->bytes_to_send = 0;
  conn->bytes_have_send = 0;
  conn->iv_count = 0;
  conn->iv[0].iov_base = conn->iv[1].iov_base = NULL;
  conn->iv[0].iov_len = conn->iv[1].iov_len = 0;
  conn->content_length = 0;
  conn->has_host = 0;
  conn->body_offset = 0;
  conn->request_len = 0;
  conn->method = conn->url = conn->version = NULL;
  conn->http_minor = 0;
  conn->keep_alive = 1;
  conn->check_state = CHECK_STATE_REQUESTLINE;

  epoll_mod(conn->fd, EPOLLIN, conn);
  if (conn->read_idx > 0) process_request(conn); /* 立刻处理流水线里的下一个请求 */
}

/* ------------------ 回调函数 ------------------ */
static void read_callback(int fd, http_conn_t *conn) {
  conn->last_active = time(NULL);

  if (conn->read_idx >= READ_BUF_SIZE) { /* 上次就满了，还没凑出完整请求 */
    process_request(conn);
    return;
  }

  ssize_t n;
  do {
    n = recv(fd, conn->read_buf + conn->read_idx, (size_t)(READ_BUF_SIZE - conn->read_idx), 0);
  } while (n < 0 && errno == EINTR);

  if (n == 0) { /* 对端关闭 */
    conn_free(conn);
    return;
  }
  if (n < 0) {
    if (errno == EAGAIN || errno == EWOULDBLOCK) return;
    perror("recv");
    conn_free(conn);
    return;
  }
  conn->read_idx += (int)n;
  process_request(conn);
}

static void write_callback(int fd, http_conn_t *conn) {
  conn->last_active = time(NULL);

  if (conn->bytes_to_send <= 0) {
    finish_response(conn);
    return;
  }

  ssize_t n = writev(fd, conn->iv, conn->iv_count);
  if (n < 0) {
    if (errno == EINTR) return;
    if (errno == EAGAIN || errno == EWOULDBLOCK) return; /* 发送缓冲区满，等下次 EPOLLOUT */
    perror("writev");
    conn_free(conn);
    return;
  }
  if (n == 0) return;

  conn->bytes_have_send += (int)n;
  conn->bytes_to_send -= (int)n;

  /* 按写出去的字节数推进 iovec 数组 */
  ssize_t left = n;
  for (int i = 0; i < conn->iv_count && left > 0; i++) {
    if ((size_t)left >= conn->iv[i].iov_len) {
      left -= (ssize_t)conn->iv[i].iov_len;
      conn->iv[i].iov_len = 0;
    } else {
      conn->iv[i].iov_base = (char *)conn->iv[i].iov_base + left;
      conn->iv[i].iov_len -= (size_t)left;
      left = 0;
    }
  }

  if (conn->bytes_to_send == 0) finish_response(conn);
}

/* ------------------ 监听套接字处理 ------------------ */
static void accept_callback(int fd, http_conn_t *listen_conn) {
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

    http_conn_t *conn = conn_new(client_fd);
    if (!conn) {
      close(client_fd);
      continue;
    }
    conn->read_cb = read_callback;
    conn->write_cb = write_callback;
    conn_list_add(conn);
    if (epoll_add(client_fd, EPOLLIN, conn) == -1) {
      perror("epoll_add");
      conn_free(conn);
      continue;
    }
    printf("Accepted fd=%d from %s:%d\n", client_fd, inet_ntoa(client_addr.sin_addr),
           ntohs(client_addr.sin_port));
  }
}

/* ------------------ 空闲连接回收 ------------------ */
static void close_idle_connections(void) {
  time_t now = time(NULL);
  http_conn_t *conn = g_conn_head;
  while (conn) {
    http_conn_t *next = conn->next;
    if (now - conn->last_active > IDLE_TIMEOUT) {
      printf("Close idle connection fd=%d\n", conn->fd);
      conn_free(conn);
    }
    conn = next;
  }
}

/* ------------------ Main ------------------ */
int main(void) {
  signal(SIGPIPE, SIG_IGN); /* 对端提前关闭时 writev 会触发 SIGPIPE，忽略之 */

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
  addr.sin_port = htons(SERVER_PORT);
  if (bind(server_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    perror("bind");
    return 1;
  }
  if (listen(server_fd, SOMAXCONN) < 0) {
    perror("listen");
    return 1;
  }

  http_conn_t *listen_conn = conn_new(server_fd);
  if (!listen_conn) {
    perror("conn_new");
    return 1;
  }
  listen_conn->is_listening = 1;
  listen_conn->read_cb = accept_callback;
  if (epoll_add(server_fd, EPOLLIN, listen_conn) == -1) {
    perror("epoll_add");
    return 1;
  }

  printf("HTTP Server (Single Reactor) running on port %d\n", SERVER_PORT);
  printf("Doc root: %s\n", WEB_ROOT);

  struct epoll_event events[MAX_EVENTS];
  while (1) {
    int n = epoll_wait(g_epoll_fd, events, MAX_EVENTS, 1000); /* 1 秒超时，顺便扫空闲连接 */
    if (n < 0) {
      if (errno == EINTR) continue;
      perror("epoll_wait");
      break;
    }
    for (int i = 0; i < n; i++) {
      http_conn_t *conn = (http_conn_t *)events[i].data.ptr;
      uint32_t ev = events[i].events;
      if (ev & EPOLLIN) {
        conn->read_cb(conn->fd, conn);
      } else if (ev & EPOLLOUT) {
        conn->write_cb(conn->fd, conn);
      } else if (ev & (EPOLLERR | EPOLLHUP)) {
        if (!conn->is_listening) conn_free(conn);
      }
    }
    close_idle_connections();
  }

  close(server_fd);
  close(g_epoll_fd);
  return 0;
}
