/*
 * 基于单线程 Reactor 的 WebSocket 回显服务器
 *   - 握手：解析 HTTP Upgrade 请求，计算 Sec-WebSocket-Accept（SHA-1 + Base64）
 *   - 帧  ：FIN / opcode / MASK / payload len（7 / 16 / 64 位），客户端帧必须带掩码
 *   - 支持 text / binary 回显、ping → pong、close 握手
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define WS_PORT 8081
#define IN_BUF_SIZE 8192
#define OUT_BUF_SIZE 16384
#define MAX_FRAME_SIZE 4096
#define HANDSHAKE_MAX 4096
#define MAX_EVENTS 64
#define IDLE_TIMEOUT 60 /* 秒 */
#define WS_GUID "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

typedef struct ws_conn {
  int fd;
  int is_listening;
  int handshake_done;
  int close_after_flush; /* 发完 out_buf 就关闭（协议错误 / close 握手） */

  char in_buf[IN_BUF_SIZE];
  int in_len;

  char out_buf[OUT_BUF_SIZE];
  int out_len;
  int out_sent;

  time_t last_active;
  struct ws_conn *prev;
  struct ws_conn *next;
} ws_conn_t;

static int g_epoll_fd = -1;
static ws_conn_t *g_conn_head = NULL;

/* ------------------ epoll / 连接管理 ------------------ */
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

static void conn_list_add(ws_conn_t *c) {
  c->prev = NULL;
  c->next = g_conn_head;
  if (g_conn_head) g_conn_head->prev = c;
  g_conn_head = c;
}

static void conn_list_remove(ws_conn_t *c) {
  if (c->prev)
    c->prev->next = c->next;
  else if (g_conn_head == c)
    g_conn_head = c->next;
  if (c->next) c->next->prev = c->prev;
  c->prev = c->next = NULL;
}

static ws_conn_t *conn_new(int fd) {
  ws_conn_t *c = (ws_conn_t *)calloc(1, sizeof(ws_conn_t));
  if (!c) return NULL;
  c->fd = fd;
  c->last_active = time(NULL);
  return c;
}

static void ws_conn_free(ws_conn_t *c) {
  if (!c) return;
  if (c->is_listening) {
    free(c);
    return;
  }
  conn_list_remove(c);
  if (c->fd >= 0) {
    epoll_ctl(g_epoll_fd, EPOLL_CTL_DEL, c->fd, NULL);
    close(c->fd);
    c->fd = -1;
  }
  free(c);
}

/* ------------------ SHA-1（RFC 3174） ------------------ */
typedef struct {
  uint32_t state[5];
  uint32_t count[2];
  unsigned char buffer[64];
} sha1_ctx_t;

#define ROTLEFT(a, b) (((a) << (b)) | ((a) >> (32 - (b))))

static void sha1_transform(uint32_t state[5], const unsigned char block[64]) {
  uint32_t w[80];
  for (int i = 0; i < 16; i++) {
    w[i] = ((uint32_t)block[i * 4] << 24) | ((uint32_t)block[i * 4 + 1] << 16) |
           ((uint32_t)block[i * 4 + 2] << 8) | (uint32_t)block[i * 4 + 3];
  }
  for (int i = 16; i < 80; i++) w[i] = ROTLEFT(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);

  uint32_t a = state[0], b = state[1], c = state[2], d = state[3], e = state[4];
  for (int i = 0; i < 80; i++) {
    uint32_t f, k;
    if (i < 20) {
      f = (b & c) | ((~b) & d);
      k = 0x5A827999;
    } else if (i < 40) {
      f = b ^ c ^ d;
      k = 0x6ED9EBA1;
    } else if (i < 60) {
      f = (b & c) | (b & d) | (c & d);
      k = 0x8F1BBCDC;
    } else {
      f = b ^ c ^ d;
      k = 0xCA62C1D6;
    }
    uint32_t t = ROTLEFT(a, 5) + f + e + k + w[i];
    e = d;
    d = c;
    c = ROTLEFT(b, 30);
    b = a;
    a = t;
  }
  state[0] += a;
  state[1] += b;
  state[2] += c;
  state[3] += d;
  state[4] += e;
}

static void sha1_init(sha1_ctx_t *ctx) {
  ctx->state[0] = 0x67452301;
  ctx->state[1] = 0xEFCDAB89;
  ctx->state[2] = 0x98BADCFE;
  ctx->state[3] = 0x10325476;
  ctx->state[4] = 0xC3D2E1F0;
  ctx->count[0] = ctx->count[1] = 0;
}

static void sha1_update(sha1_ctx_t *ctx, const unsigned char *data, size_t len) {
  size_t i = 0;
  size_t j = (ctx->count[0] >> 3) & 63;
  uint32_t bits = (uint32_t)(len << 3);
  if ((ctx->count[0] += bits) < bits) ctx->count[1]++;
  ctx->count[1] += (uint32_t)(len >> 29);

  size_t part = 64 - j;
  if (len >= part) {
    memcpy(&ctx->buffer[j], data, part);
    sha1_transform(ctx->state, ctx->buffer);
    for (i = part; i + 63 < len; i += 64) sha1_transform(ctx->state, &data[i]);
    j = 0;
  }
  memcpy(&ctx->buffer[j], &data[i], len - i);
}

static void sha1_final(sha1_ctx_t *ctx, unsigned char digest[20]) {
  unsigned char finalcount[8];
  for (int i = 0; i < 8; i++) {
    finalcount[i] = (unsigned char)((ctx->count[(i >= 4) ? 0 : 1] >> ((3 - (i & 3)) * 8)) & 0xFF);
  }
  unsigned char pad = 0x80;
  sha1_update(ctx, &pad, 1);
  while ((ctx->count[0] & 504) != 448) {
    pad = 0x00;
    sha1_update(ctx, &pad, 1);
  }
  sha1_update(ctx, finalcount, 8);
  for (int i = 0; i < 20; i++) {
    digest[i] = (unsigned char)((ctx->state[i >> 2] >> ((3 - (i & 3)) * 8)) & 0xFF);
  }
}

/* ------------------ Base64（只用于 20 字节摘要） ------------------ */
static void base64_encode(const unsigned char *in, size_t len, char *out) {
  static const char tbl[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  size_t i = 0, o = 0;
  while (i + 3 <= len) {
    uint32_t v = ((uint32_t)in[i] << 16) | ((uint32_t)in[i + 1] << 8) | in[i + 2];
    out[o++] = tbl[(v >> 18) & 63];
    out[o++] = tbl[(v >> 12) & 63];
    out[o++] = tbl[(v >> 6) & 63];
    out[o++] = tbl[v & 63];
    i += 3;
  }
  if (len - i == 1) {
    uint32_t v = (uint32_t)in[i] << 16;
    out[o++] = tbl[(v >> 18) & 63];
    out[o++] = tbl[(v >> 12) & 63];
    out[o++] = '=';
    out[o++] = '=';
  } else if (len - i == 2) {
    uint32_t v = ((uint32_t)in[i] << 16) | ((uint32_t)in[i + 1] << 8);
    out[o++] = tbl[(v >> 18) & 63];
    out[o++] = tbl[(v >> 12) & 63];
    out[o++] = tbl[(v >> 6) & 63];
    out[o++] = '=';
  }
  out[o] = '\0';
}

/* Sec-WebSocket-Accept = base64(SHA1(key + GUID)) */
static void ws_compute_accept(const char *key, char *out) {
  char buf[256];
  snprintf(buf, sizeof(buf), "%s%s", key, WS_GUID);
  sha1_ctx_t ctx;
  unsigned char digest[20];
  sha1_init(&ctx);
  sha1_update(&ctx, (const unsigned char *)buf, strlen(buf));
  sha1_final(&ctx, digest);
  base64_encode(digest, 20, out);
}

/* ------------------ 握手解析 ------------------ */
static const char *ci_strstr(const char *haystack, const char *needle) {
  size_t nlen = strlen(needle);
  if (nlen == 0) return haystack;
  for (const char *p = haystack; *p; p++) {
    if (strncasecmp(p, needle, nlen) == 0) return p;
  }
  return NULL;
}

/* 在握手请求中查找某个头部字段（大小写不敏感），找到返回 1 */
static int ws_find_header(const char *req, const char *name, char *value, size_t val_size) {
  size_t name_len = strlen(name);
  const char *line = strstr(req, "\r\n");
  if (!line) return 0;
  line += 2;
  while (*line && strncmp(line, "\r\n", 2) != 0) {
    const char *eol = strstr(line, "\r\n");
    if (!eol) break;
    if (strncasecmp(line, name, name_len) == 0 && line[name_len] == ':') {
      const char *v = line + name_len + 1;
      while (v < eol && (*v == ' ' || *v == '\t')) v++;
      size_t len = (size_t)(eol - v);
      if (len >= val_size) len = val_size - 1;
      memcpy(value, v, len);
      value[len] = '\0';
      return 1;
    }
    line = eol + 2;
  }
  return 0;
}

/*
 * 尝试解析握手请求：
 *   1 = 握手成功（101 响应已放进 out_buf）
 *   0 = 数据还不完整
 *  -1 = 握手非法（400 响应已放进 out_buf，flush 后关闭）
 *  -2 = 直接关闭（请求头过大或内部错误）
 */
static int ws_try_handshake(ws_conn_t *c) {
  int limit = c->in_len < HANDSHAKE_MAX ? c->in_len : HANDSHAKE_MAX;
  int header_end = -1;
  for (int i = 0; i + 3 < limit; i++) {
    if (memcmp(c->in_buf + i, "\r\n\r\n", 4) == 0) {
      header_end = i + 4;
      break;
    }
  }
  if (header_end < 0) {
    if (c->in_len >= HANDSHAKE_MAX) return -2;
    return 0;
  }

  char req[HANDSHAKE_MAX + 1];
  memcpy(req, c->in_buf, (size_t)header_end);
  req[header_end] = '\0';

  char key[128] = {0}, upgrade[64] = {0}, connection[128] = {0}, version[32] = {0};
  int ok = 1;
  if (strncmp(req, "GET ", 4) != 0) ok = 0;
  if (ok && (!ws_find_header(req, "Sec-WebSocket-Key", key, sizeof(key)) || key[0] == '\0')) ok = 0;
  if (ok && (!ws_find_header(req, "Upgrade", upgrade, sizeof(upgrade)) || strcasecmp(upgrade, "websocket") != 0))
    ok = 0;
  if (ok && (!ws_find_header(req, "Connection", connection, sizeof(connection)) ||
             ci_strstr(connection, "upgrade") == NULL))
    ok = 0;
  if (ok && (!ws_find_header(req, "Sec-WebSocket-Version", version, sizeof(version)) ||
             strcmp(version, "13") != 0))
    ok = 0;

  if (!ok) {
    int n = snprintf(c->out_buf, OUT_BUF_SIZE,
                     "HTTP/1.1 400 Bad Request\r\n"
                     "Sec-WebSocket-Version: 13\r\n"
                     "Content-Length: 0\r\n"
                     "Connection: close\r\n\r\n");
    c->out_len = n;
    c->out_sent = 0;
    c->close_after_flush = 1;
    printf("WebSocket handshake rejected: fd=%d\n", c->fd);
    return -1;
  }

  char accept[64];
  ws_compute_accept(key, accept);
  int n = snprintf(c->out_buf, OUT_BUF_SIZE,
                   "HTTP/1.1 101 Switching Protocols\r\n"
                   "Upgrade: websocket\r\n"
                   "Connection: Upgrade\r\n"
                   "Sec-WebSocket-Accept: %s\r\n\r\n",
                   accept);
  if (n <= 0 || n >= OUT_BUF_SIZE) return -2;
  c->out_len = n;
  c->out_sent = 0;

  /* 把握手请求从输入缓冲区移除，后面可能已经跟着第一帧 */
  memmove(c->in_buf, c->in_buf + header_end, (size_t)(c->in_len - header_end));
  c->in_len -= header_end;
  c->handshake_done = 1;
  printf("WebSocket handshake ok: fd=%d accept=%s\n", c->fd, accept);
  return 1;
}

/* ------------------ WebSocket 帧 ------------------ */
/* 往 out_buf 追加一个服务端帧（FIN=1，不掩码）；空间不够返回 -1 */
static int ws_send_frame(ws_conn_t *c, int opcode, const unsigned char *data, size_t len) {
  if (c->out_len + 10 + (int)len > OUT_BUF_SIZE) return -1;
  unsigned char *o = (unsigned char *)c->out_buf + c->out_len;
  int n = 0;
  o[n++] = (unsigned char)(0x80 | (opcode & 0x0F));
  if (len < 126) {
    o[n++] = (unsigned char)len;
  } else if (len <= 0xFFFF) {
    o[n++] = 126;
    o[n++] = (unsigned char)((len >> 8) & 0xFF);
    o[n++] = (unsigned char)(len & 0xFF);
  } else {
    o[n++] = 127;
    for (int i = 7; i >= 0; i--) o[n++] = (unsigned char)((len >> (i * 8)) & 0xFF);
  }
  if (len > 0) memcpy(o + n, data, len);
  n += (int)len;
  c->out_len += n;
  return 0;
}

/* 发送 close 帧并标记关闭（协议错误时用） */
static void ws_fail(ws_conn_t *c, int code) {
  unsigned char payload[2] = {(unsigned char)((code >> 8) & 0xFF), (unsigned char)(code & 0xFF)};
  ws_send_frame(c, 0x8, payload, 2);
  c->close_after_flush = 1;
}

/*
 * 尝试从 in_buf 解析一个完整帧：
 *   > 0 : 消费的字节数（响应已追加到 out_buf）
 *   0   : 数据不够，或 out_buf 暂时放不下
 *  -1   : 协议错误（已安排 close 帧并标记关闭）
 */
static int ws_try_frame(ws_conn_t *c) {
  unsigned char *p = (unsigned char *)c->in_buf;
  if (c->in_len < 2) return 0;

  unsigned char b0 = p[0], b1 = p[1];
  int fin = (b0 & 0x80) != 0;
  int rsv = b0 & 0x70;
  int opcode = b0 & 0x0F;
  int masked = (b1 & 0x80) != 0;
  uint64_t len = b1 & 0x7F;
  int pos = 2;

  if (rsv != 0) { /* 没有协商任何扩展，RSV 必须为 0 */
    ws_fail(c, 1002);
    return -1;
  }
  if (!masked) { /* 客户端发来的帧必须带掩码 */
    ws_fail(c, 1002);
    return -1;
  }
  if (len == 126) {
    if (c->in_len < pos + 2) return 0;
    len = ((uint64_t)p[pos] << 8) | p[pos + 1];
    pos += 2;
  } else if (len == 127) {
    if (c->in_len < pos + 8) return 0;
    len = 0;
    for (int i = 0; i < 8; i++) len = (len << 8) | p[pos + i];
    pos += 8;
  }

  if (opcode >= 0x8) { /* 控制帧：不能分片，负载不能超过 125 字节 */
    if (!fin || len > 125) {
      ws_fail(c, 1002);
      return -1;
    }
    if (opcode == 0x8 && len == 1) { /* close 帧要么没负载，要么带 2 字节状态码 */
      ws_fail(c, 1002);
      return -1;
    }
  }
  if (len > MAX_FRAME_SIZE) {
    ws_fail(c, 1009); /* Message Too Big */
    return -1;
  }
  if ((uint64_t)c->in_len < (uint64_t)pos + 4 + len) return 0; /* 帧还没收全 */
  if (c->out_len + 10 + (int)len > OUT_BUF_SIZE) return 0;     /* 输出缓冲暂时放不下 */

  unsigned char mask[4];
  memcpy(mask, p + pos, 4);
  pos += 4;
  unsigned char *payload = p + pos;
  for (uint64_t i = 0; i < len; i++) payload[i] ^= mask[i & 3]; /* 去掩码 */

  int consumed = pos + (int)len;
  switch (opcode) {
    case 0x1: /* text */
    case 0x2: /* binary */
      if (!fin) { /* 演示服务器不支持分片消息 */
        ws_fail(c, 1003);
        return -1;
      }
      ws_send_frame(c, opcode, payload, (size_t)len); /* 原样回显 */
      break;
    case 0x8: /* close：回一个 close 帧，然后关闭 */
      ws_send_frame(c, 0x8, payload, (size_t)(len >= 2 ? 2 : 0));
      c->close_after_flush = 1;
      break;
    case 0x9: /* ping → pong，负载原样带回 */
      ws_send_frame(c, 0xA, payload, (size_t)len);
      break;
    case 0xA: /* pong：忽略 */
      break;
    default:
      ws_fail(c, 1003); /* 不支持的 opcode（含 continuation） */
      return -1;
  }
  return consumed;
}

/* 尽可能多地把 in_buf 里的完整帧处理掉 */
static void ws_process_frames(ws_conn_t *c) {
  while (c->in_len > 0 && !c->close_after_flush) {
    int consumed = ws_try_frame(c);
    if (consumed <= 0) break;
    if (consumed > c->in_len) consumed = c->in_len;
    memmove(c->in_buf, c->in_buf + consumed, (size_t)(c->in_len - consumed));
    c->in_len -= consumed;
  }
}

/*
 * 把 out_buf 尽量发出去：
 *   返回 0 表示连接还活着（可能还有数据没发完，已注册 EPOLLOUT）
 *   返回 -1 表示应当关闭并释放连接
 */
static int ws_flush(ws_conn_t *c) {
  while (c->out_sent < c->out_len) {
    ssize_t n = send(c->fd, c->out_buf + c->out_sent, (size_t)(c->out_len - c->out_sent), MSG_NOSIGNAL);
    if (n > 0) {
      c->out_sent += (int)n;
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      epoll_mod(c->fd, EPOLLIN | EPOLLOUT, c);
      return 0;
    }
    return -1;
  }
  c->out_len = 0;
  c->out_sent = 0;
  if (c->close_after_flush) return -1;
  epoll_mod(c->fd, EPOLLIN, c);
  return 0;
}

/* ------------------ 回调函数 ------------------ */
static void ws_read_callback(ws_conn_t *c) {
  c->last_active = time(NULL);
  if (c->in_len >= IN_BUF_SIZE) {
    ws_conn_free(c);
    return;
  }

  ssize_t n;
  do {
    n = recv(c->fd, c->in_buf + c->in_len, (size_t)(IN_BUF_SIZE - c->in_len), 0);
  } while (n < 0 && errno == EINTR);
  if (n == 0) {
    ws_conn_free(c);
    return;
  }
  if (n < 0) {
    if (errno == EAGAIN || errno == EWOULDBLOCK) return;
    ws_conn_free(c);
    return;
  }
  c->in_len += (int)n;

  if (!c->handshake_done) {
    int r = ws_try_handshake(c);
    if (r == 0) return;
    if (r == -2) {
      ws_conn_free(c);
      return;
    }
    if (r == -1) {
      ws_flush(c);
      ws_conn_free(c);
      return;
    }
  }

  for (int guard = 0; guard < 16; guard++) {
    int before = c->in_len;
    ws_process_frames(c);
    if (ws_flush(c) < 0) {
      ws_conn_free(c);
      return;
    }
    if (c->out_len > 0) return;                    /* 还有数据没发完，等 EPOLLOUT */
    if (c->in_len == 0 || c->in_len == before) return; /* 没有新进展：等更多数据 */
  }
}

static void ws_write_callback(ws_conn_t *c) {
  c->last_active = time(NULL);
  if (ws_flush(c) < 0) ws_conn_free(c);
}

static void ws_accept_callback(int fd, ws_conn_t *listen_conn) {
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

    ws_conn_t *c = conn_new(client_fd);
    if (!c) {
      close(client_fd);
      continue;
    }
    conn_list_add(c);
    if (epoll_add(client_fd, EPOLLIN, c) == -1) {
      perror("epoll_add");
      ws_conn_free(c);
      continue;
    }
    printf("Accepted fd=%d from %s:%d\n", client_fd, inet_ntoa(client_addr.sin_addr),
           ntohs(client_addr.sin_port));
  }
}

static void close_idle_connections(void) {
  time_t now = time(NULL);
  ws_conn_t *c = g_conn_head;
  while (c) {
    ws_conn_t *next = c->next;
    if (now - c->last_active > IDLE_TIMEOUT) {
      printf("Close idle connection fd=%d\n", c->fd);
      ws_conn_free(c);
    }
    c = next;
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
  addr.sin_port = htons(WS_PORT);
  if (bind(server_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
    perror("bind");
    return 1;
  }
  if (listen(server_fd, SOMAXCONN) < 0) {
    perror("listen");
    return 1;
  }

  ws_conn_t *listen_conn = conn_new(server_fd);
  if (!listen_conn) {
    perror("conn_new");
    return 1;
  }
  listen_conn->is_listening = 1;
  if (epoll_add(server_fd, EPOLLIN, listen_conn) == -1) {
    perror("epoll_add");
    return 1;
  }

  printf("WebSocket echo server (Single Reactor) running on port %d\n", WS_PORT);

  struct epoll_event events[MAX_EVENTS];
  while (1) {
    int n = epoll_wait(g_epoll_fd, events, MAX_EVENTS, 1000);
    if (n < 0) {
      if (errno == EINTR) continue;
      perror("epoll_wait");
      break;
    }
    for (int i = 0; i < n; i++) {
      ws_conn_t *c = (ws_conn_t *)events[i].data.ptr;
      uint32_t ev = events[i].events;
      if (ev & EPOLLIN) {
        if (c->is_listening)
          ws_accept_callback(c->fd, c);
        else
          ws_read_callback(c);
      } else if (ev & EPOLLOUT) {
        ws_write_callback(c);
      } else if (ev & (EPOLLERR | EPOLLHUP)) {
        if (!c->is_listening) ws_conn_free(c);
      }
    }
    close_idle_connections();
  }

  close(server_fd);
  close(g_epoll_fd);
  return 0;
}
