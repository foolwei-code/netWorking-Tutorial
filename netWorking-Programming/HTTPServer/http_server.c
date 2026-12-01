/*
 * 单线程单 Reactor 实现的 HTTP 服务器
 * 参考游双《Linux高性能服务器编程》
 */
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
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
#include <unistd.h>

#define SERVER_PORT  8080
#define BUFFER_SIZE  2048
#define MAX_EVENTS   1024
#define WEB_ROOT     "./www" /* 假设存在该目录，里面放 index.html */

/* ------------------ 状态机与宏定义 ------------------ */
const char *ok_200_title = "OK";
const char *error_400_title = "Bad Request";
const char *error_400_form = "Your request has bad syntax or is inherently impossible to satisfy.\n";
const char *error_404_title = "Not Found";
const char *error_404_form = "The requested file was not found on this server.\n";
const char *error_500_title = "Internal Error";
const char *error_500_form = "There was an unusual problem serving the requested file.\n";

// 主状态机状态
typedef enum CHECK_STATE { CHECK_STATE_REQUESTLINE = 0, CHECK_STATE_HEADER, CHECK_STATE_CONTENT } CHECK_STATE;
// 行的读取状态
typedef enum LINE_STATUS { LINE_OK = 0, LINE_BAD, LINE_OPEN } LINE_STATUS;
// HTTP 请求处理结果
typedef enum HTTP_CODE { NO_REQUEST, GET_REQUEST, BAD_REQUEST, NO_RESOURCE, FORBIDDEN_REQUEST, FILE_REQUEST, INTERNAL_ERROR, CLOSED_CONNECTION } HTTP_CODE;

struct http_conn;

/* ------------------ Reactor 基础结构 ------------------ */
typedef void (*handler_t)(int, struct http_conn *);
typedef struct http_conn {
    int fd;
    char read_buf[BUFFER_SIZE];
    int read_idx;
    int checked_idx; // 当前正在分析的字符在 read_buf 中的位置
    int start_line;  // 当前行在 read_buf 中的起始位置
    
    char write_buf[BUFFER_SIZE];
    int write_idx;
    int bytes_to_send;
    int bytes_have_send;
    
    // 解析结果
    char *url;
    char *method;
    char *version;
    char *host;
    int content_length;
    int linger; // 是否保持连接 (Keep-Alive)
    
    CHECK_STATE check_state; // 主状态机状态
    handler_t read_cb;
    handler_t write_cb;
    
    // 目标文件信息
    char real_file[256];
    struct stat file_stat;
    char *file_address;
    struct iovec iv[2]; // 用于 writev 聚集写
    int iv_count;
} http_conn_t;

static int g_epoll_fd = -1;
static int g_server_fd = -1;
static const char *g_doc_root = WEB_ROOT;

/* ------------------ 基础工具函数 ------------------ */
static int set_nonblocking(int fd) {
    int old_option = fcntl(fd, F_GETFL);
    int new_option = old_option | O_NONBLOCK;
    fcntl(fd, F_SETFL, new_option);
    return old_option;
}

static void epoll_add(int fd, uint32_t events, void *ptr) {
    struct epoll_event ev;
    bzero(&ev, sizeof(ev));
    ev.events = events;
    ev.data.ptr = ptr;
    epoll_ctl(g_epoll_fd, EPOLL_CTL_ADD, fd, &ev);
}

static void epoll_mod(int fd, uint32_t events, void *ptr) {
    struct epoll_event ev;
    bzero(&ev, sizeof(ev));
    ev.events = events;
    ev.data.ptr = ptr;
    epoll_ctl(g_epoll_fd, EPOLL_CTL_MOD, fd, &ev);
}

static http_conn_t *conn_new(int fd) {
    http_conn_t *conn = (http_conn_t *)calloc(1, sizeof(http_conn_t));
    if (!conn) return NULL;
    conn->fd = fd;
    conn->linger = 1; // 默认长连接
    return conn;
}

static void conn_free(http_conn_t *conn) {
    if (!conn) return;
    if (conn->fd >= 0) {
        epoll_ctl(g_epoll_fd, EPOLL_CTL_DEL, conn->fd, NULL);
        close(conn->fd);
    }
    // 如果映射了文件，需在这里 munmap
    free(conn);
}

/* ------------------ FSM 解析 HTTP ------------------ */
// 从 read_buf 中获取一行
static LINE_STATUS parse_line(http_conn_t *conn) {
    char temp;
    for (; conn->checked_idx < conn->read_idx; ++conn->checked_idx) {
        temp = conn->read_buf[conn->checked_idx];
        if (temp == '\r') {
            if (conn->checked_idx + 1 == conn->read_idx) return LINE_OPEN;
            else if (conn->read_buf[conn->checked_idx + 1] == '\n') {
                conn->read_buf[conn->checked_idx++] = '\0';
                conn->read_buf[conn->checked_idx++] = '\0';
                return LINE_OK;
            }
            return LINE_BAD;
        } else if (temp == '\n') {
            if (conn->checked_idx > 1 && conn->read_buf[conn->checked_idx - 1] == '\r') {
                conn->read_buf[conn->checked_idx - 1] = '\0';
                conn->read_buf[conn->checked_idx++] = '\0';
                return LINE_OK;
            }
            return LINE_BAD;
        }
    }
    return LINE_OPEN; // 数据还没发完
}

// 解析请求行
static HTTP_CODE parse_request_line(http_conn_t *conn, char *text) {
    conn->method = strpbrk(text, " \t");
    if (!conn->method) return BAD_REQUEST;
    *conn->method++ = '\0';
    
    if (strcasecmp(text, "GET") == 0) {
        // 可以扩展 POST 等
    } else {
        return BAD_REQUEST;
    }
    
    conn->method += strspn(conn->method, " \t");
    conn->url = strpbrk(conn->method, " \t");
    if (!conn->url) return BAD_REQUEST;
    *conn->url++ = '\0';
    
    conn->url += strspn(conn->url, " \t");
    conn->version = strpbrk(conn->url, " \t");
    if (!conn->version) return BAD_REQUEST;
    *conn->version++ = '\0';
    
    if (strcasecmp(conn->version, "HTTP/1.1") != 0) return BAD_REQUEST;
    
    if (strncasecmp(conn->url, "http://", 7) == 0) {
        conn->url += 7;
        conn->url = strchr(conn->url, '/');
    }
    if (!conn->url || conn->url[0] != '/') return BAD_REQUEST;
    if (strlen(conn->url) == 1) conn->url = "/index.html"; // 默认主页
    
    conn->check_state = CHECK_STATE_HEADER;
    return NO_REQUEST;
}

// 解析请求头
static HTTP_CODE parse_headers(http_conn_t *conn, char *text) {
    if (text[0] == '\0') { // 遇到空行，头部结束
        if (conn->content_length != 0) {
            conn->check_state = CHECK_STATE_CONTENT;
            return NO_REQUEST;
        }
        return GET_REQUEST;
    } else if (strncasecmp(text, "Connection:", 11) == 0) {
        text += 11;
        text += strspn(text, " \t");
        if (strcasecmp(text, "keep-alive") == 0) conn->linger = 1;
        else if (strcasecmp(text, "close") == 0) conn->linger = 0;
    } else if (strncasecmp(text, "Content-Length:", 15) == 0) {
        text += 15;
        text += strspn(text, " \t");
        conn->content_length = atoi(text);
    }
    return NO_REQUEST;
}

// 解析请求体 (此处简化，仅判断是否读完)
static HTTP_CODE parse_content(http_conn_t *conn, char *text) {
    (void)text; // 简单的 GET 请求暂不处理 body
    if (conn->read_idx - conn->checked_idx >= conn->content_length) {
        return GET_REQUEST;
    }
    return NO_REQUEST;
}

// 核心 FSM 驱动
static HTTP_CODE process_read(http_conn_t *conn) {
    LINE_STATUS line_status = LINE_OPEN;
    HTTP_CODE ret = NO_REQUEST;
    char *text = NULL;

    while (1) {
        // 1. 从缓冲区获取一行
        line_status = parse_line(conn);
        if (line_status == LINE_BAD) return BAD_REQUEST;
        else if (line_status == LINE_OPEN) break; // 数据不完整，退出等待下一次 EPOLLIN

        text = &conn->read_buf[conn->start_line];
        conn->start_line = conn->checked_idx;

        // 2. 状态机流转
        switch (conn->check_state) {
            case CHECK_STATE_REQUESTLINE:
                ret = parse_request_line(conn, text);
                if (ret == BAD_REQUEST) return BAD_REQUEST;
                break;
            case CHECK_STATE_HEADER:
                ret = parse_headers(conn, text);
                if (ret == BAD_REQUEST) return BAD_REQUEST;
                else if (ret == GET_REQUEST) return GET_REQUEST; // 请求完整
                break;
            case CHECK_STATE_CONTENT:
                ret = parse_content(conn, text);
                if (ret == GET_REQUEST) return GET_REQUEST;
                line_status = LINE_OPEN; // 强制跳出不继续读行
                break;
            default:
                return INTERNAL_ERROR;
        }
    }
    return NO_REQUEST; // 请求不完整，需继续读
}

/* ------------------ 组装 HTTP 响应 ------------------ */
static void add_response(http_conn_t *conn, const char *format, ...) {
    va_list arg_list;
    va_start(arg_list, format);
    int len = vsnprintf(conn->write_buf + conn->write_idx, BUFFER_SIZE - conn->write_idx, format, arg_list);
    conn->write_idx += len;
    va_end(arg_list);
}

static void add_status_line(http_conn_t *conn, int status, const char *title) {
    add_response(conn, "HTTP/1.1 %d %s\r\n", status, title);
}
static void add_headers(http_conn_t *conn, int content_length) {
    add_response(conn, "Content-Length: %d\r\n", content_length);
    add_response(conn, "Connection: %s\r\n", conn->linger ? "keep-alive" : "close");
    add_response(conn, "Content-Type: text/html\r\n"); // 简易
    add_response(conn, "\r\n");
}
static void add_content(http_conn_t *conn, const char *content) {
    add_response(conn, "%s", content);
}

static void process_write(http_conn_t *conn, HTTP_CODE ret) {
    switch (ret) {
        case INTERNAL_ERROR:
            add_status_line(conn, 500, error_500_title);
            add_headers(conn, strlen(error_500_form));
            add_content(conn, error_500_form);
            break;
        case BAD_REQUEST:
            add_status_line(conn, 400, error_400_title);
            add_headers(conn, strlen(error_400_form));
            add_content(conn, error_400_form);
            break;
        case NO_RESOURCE:
            add_status_line(conn, 404, error_404_title);
            add_headers(conn, strlen(error_404_form));
            add_content(conn, error_404_form);
            break;
        case FILE_REQUEST:
            add_status_line(conn, 200, ok_200_title);
            if (conn->file_stat.st_size != 0) {
                add_headers(conn, conn->file_stat.st_size);
                conn->iv[0].iov_base = conn->write_buf;
                conn->iv[0].iov_len = conn->write_idx;
                conn->iv[1].iov_base = conn->file_address;
                conn->iv[1].iov_len = conn->file_stat.st_size;
                conn->iv_count = 2;
                conn->bytes_to_send = conn->write_idx + conn->file_stat.st_size;
                return;
            } else {
                add_headers(conn, 0);
            }
            break;
        default:
            return;
    }
    conn->iv[0].iov_base = conn->write_buf;
    conn->iv[0].iov_len = conn->write_idx;
    conn->iv_count = 1;
    conn->bytes_to_send = conn->write_idx;
}

/* ------------------ 文件映射 ------------------ */
static HTTP_CODE do_request(http_conn_t *conn) {
    snprintf(conn->real_file, 255, "%s%s", g_doc_root, conn->url);
    if (stat(conn->real_file, &conn->file_stat) < 0) return NO_RESOURCE;
    if (!(conn->file_stat.st_mode & S_IROTH)) return FORBIDDEN_REQUEST;
    if (S_ISDIR(conn->file_stat.st_mode)) return BAD_REQUEST;

    int fd = open(conn->real_file, O_RDONLY);
    conn->file_address = (char *)mmap(0, conn->file_stat.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
    close(fd);
    return FILE_REQUEST;
}

/* ------------------ 回调函数 ------------------ */
static void write_callback(int fd, http_conn_t *conn);

static void read_callback(int fd, http_conn_t *conn) {
    if (conn->read_idx >= BUFFER_SIZE) {
        conn_free(conn);
        return;
    }
    int bytes_read = recv(fd, conn->read_buf + conn->read_idx, BUFFER_SIZE - conn->read_idx, 0);
    if (bytes_read <= 0) {
        conn_free(conn);
        return;
    }
    conn->read_idx += bytes_read;
    
    // 交给 FSM 解析
    HTTP_CODE ret = process_read(conn);
    if (ret == NO_REQUEST) {
        epoll_mod(fd, EPOLLIN, conn); // 数据不够，继续监听读
        return;
    }
    
    // 根据解析结果获取资源
    int is_static_file = (ret == GET_REQUEST);
    if (is_static_file) {
        ret = do_request(conn);
    }
    
    process_write(conn, ret);
    epoll_mod(fd, EPOLLOUT, conn); // 切换监听写事件
}

static void write_callback(int fd, http_conn_t *conn) {
    if (conn->bytes_to_send == 0) {
        // 发送完毕
        epoll_mod(fd, EPOLLIN, conn);
        if (!conn->linger) conn_free(conn);
        return;
    }
    
    int bytes_write = writev(fd, conn->iv, conn->iv_count);
    if (bytes_write <= 0) {
        if (errno != EAGAIN) conn_free(conn);
        return;
    }
    
    conn->bytes_have_send += bytes_write;
    conn->bytes_to_send -= bytes_write;
    
    // 更新 iovec (简化处理，如果头部没发完，只移动头部)
    if (bytes_write >= conn->iv[0].iov_len) {
        bytes_write -= conn->iv[0].iov_len;
        conn->iv[0].iov_len = 0;
        conn->iv[1].iov_base = (char*)conn->iv[1].iov_base + bytes_write;
        conn->iv[1].iov_len -= bytes_write;
    } else {
        conn->iv[0].iov_base = (char*)conn->iv[0].iov_base + bytes_write;
        conn->iv[0].iov_len -= bytes_write;
    }
    
    if (conn->bytes_to_send == 0) {
        epoll_mod(fd, EPOLLIN, conn); // 长连接重置读取状态
        if (!conn->linger) conn_free(conn);
        // 长连接需要重置 buffer 索引
        conn->read_idx = 0; conn->checked_idx = 0; conn->start_line = 0;
        conn->write_idx = 0;
        conn->check_state = CHECK_STATE_REQUESTLINE;
    } else {
        epoll_mod(fd, EPOLLOUT, conn);
    }
}

/* ------------------ 监听套接字处理 ------------------ */
static void accept_callback(int fd, http_conn_t *listen_conn) {
    (void)listen_conn;
    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);
    
    while (1) {
        int client_fd = accept(fd, (struct sockaddr *)&client_addr, &client_len);
        if (client_fd == -1) {
            break; // 非阻塞模式下读完就退出
        }
        set_nonblocking(client_fd);
        http_conn_t *client_conn = conn_new(client_fd);
        client_conn->read_cb = read_callback;
        client_conn->write_cb = write_callback;
        epoll_add(client_fd, EPOLLIN, client_conn);
        printf("Accepted fd=%d\n", client_fd);
    }
}

/* ------------------ Main ------------------ */
int main() {
    // 建立监听
    g_server_fd = socket(AF_INET, SOCK_STREAM, 0);
    int opt = 1;
    setsockopt(g_server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    set_nonblocking(g_server_fd);

    struct sockaddr_in addr;
    bzero(&addr, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(SERVER_PORT);
    if (bind(g_server_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        return 1;
    }
    listen(g_server_fd, SOMAXCONN);

    g_epoll_fd = epoll_create1(0);
    http_conn_t *listen_conn = conn_new(g_server_fd);
    // 复用 read_cb 指针为 accept_callback
    listen_conn->read_cb = (handler_t)accept_callback; 
    epoll_add(g_server_fd, EPOLLIN, listen_conn);

    printf("HTTP Server (Single Reactor) running on port %d\n", SERVER_PORT);
    printf("Doc root: %s\n", WEB_ROOT);

    struct epoll_event events[MAX_EVENTS];
    while (1) {
        int n = epoll_wait(g_epoll_fd, events, MAX_EVENTS, -1);
        for (int i = 0; i < n; i++) {
            http_conn_t *conn = (http_conn_t *)events[i].data.ptr;
            if (events[i].events & EPOLLIN) {
                conn->read_cb(conn->fd, conn);
            }
            if (events[i].events & EPOLLOUT) {
                conn->write_cb(conn->fd, conn);
            }
        }
    }
    return 0;
}