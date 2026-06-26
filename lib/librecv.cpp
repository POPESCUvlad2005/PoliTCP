#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <poll.h>
#include <cassert>
#include <sys/timerfd.h>
#include <cstring>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

using namespace std;

std::map<int, struct connection *> cons;

struct pollfd data_fds[MAX_CONNECTIONS];
struct pollfd timer_fds[MAX_CONNECTIONS];
int fdmax = 0;

static int g_recv_buffer_bytes = 0;
static int g_listen_sockfd = -1;
static int g_next_conn_id = 0;

static void send_ctrl_ack(struct connection *con)
{
    struct poli_tcp_ctrl_hdr ctrl;
    memset(&ctrl, 0, sizeof(ctrl));
    ctrl.protocol_id = POLI_PROTOCOL_ID;
    ctrl.conn_id = (uint8_t)con->conn_id;
    ctrl.type = TYPE_CTRL;
    ctrl.ack_num = (uint16_t)con->recv_base;

    int free_bytes = con->app_buf_size - con->total_buffered;
    if (free_bytes < 0) free_bytes = 0;
    int window = free_bytes / MAX_DATA_SIZE;
    if (window > con->recv_window_size) window = con->recv_window_size;
    ctrl.recv_window = (uint16_t)window;

    sendto(con->sockfd, &ctrl, sizeof(ctrl), 0,
           (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
}

static void app_buffer_write(struct connection *con, const char *data, int len)
{
    int first = len;
    if (con->app_write_pos + first > con->app_buf_size)
        first = con->app_buf_size - con->app_write_pos;

    memcpy(con->app_buffer + con->app_write_pos, data, first);

    if (first < len) {
        memcpy(con->app_buffer, data + first, len - first);
    }

    con->app_write_pos = (con->app_write_pos + len) % con->app_buf_size;
    con->app_data_available += len;
}

int recv_data(int conn_id, char *buffer, int len)
{
    int size = 0;

    while (size == 0) {
        pthread_mutex_lock(&cons[conn_id]->con_lock);

        struct connection *con = cons[conn_id];

        if (con->app_data_available > 0) {
            int to_read = len;
            if (to_read > con->app_data_available)
                to_read = con->app_data_available;

            int first = to_read;
            if (con->app_read_pos + first > con->app_buf_size)
                first = con->app_buf_size - con->app_read_pos;

            memcpy(buffer, con->app_buffer + con->app_read_pos, first);
            if (first < to_read) {
                memcpy(buffer + first, con->app_buffer, to_read - first);
            }

            con->app_read_pos = (con->app_read_pos + to_read) % con->app_buf_size;
            con->app_data_available -= to_read;
            con->total_buffered -= to_read;
            size = to_read;
        }

        pthread_mutex_unlock(&cons[conn_id]->con_lock);

        if (size == 0)
            usleep(1000);
    }

    return size;
}

void *receiver_handler(void *arg)
{

    char segment[MAX_SEGMENT_SIZE];
    int res;
    DEBUG_PRINT("Starting receiver handler\n");

    while (1) {

        if (cons.size() == 0) {
            usleep(1000);
            continue;
        }

        int conn_id = -1;
        do {
            res = recv_message_or_timeout(segment, MAX_SEGMENT_SIZE, &conn_id);
        } while(res == -14);

        pthread_mutex_lock(&cons[conn_id]->con_lock);

        struct connection *con = cons[conn_id];

        if (res > 0) {
            struct poli_tcp_data_hdr *hdr = (struct poli_tcp_data_hdr *)segment;

            if (hdr->protocol_id == POLI_PROTOCOL_ID && hdr->type == TYPE_DATA) {
                int seq = hdr->seq_num;
                int payload_len = hdr->len;

                if (seq >= con->recv_base &&
                    seq < con->recv_base + con->recv_window_size) {

                    int idx = seq % RECV_WINDOW_MAX;

                    if (!con->recv_received[idx] &&
                        con->total_buffered + payload_len <= con->app_buf_size) {

                        memcpy(con->recv_seg_buf[idx],
                               segment + sizeof(struct poli_tcp_data_hdr),
                               payload_len);
                        con->recv_seg_len[idx] = (uint16_t)payload_len;
                        con->recv_received[idx] = 1;
                        con->total_buffered += payload_len;
                    }

                    while (con->recv_received[con->recv_base % RECV_WINDOW_MAX]) {
                        int bidx = con->recv_base % RECV_WINDOW_MAX;
                        app_buffer_write(con, con->recv_seg_buf[bidx],
                                         con->recv_seg_len[bidx]);
                        con->recv_received[bidx] = 0;
                        con->recv_base++;
                    }
                }

                send_ctrl_ack(con);
            }
        } else if (res == -1) {
            send_ctrl_ack(con);
        }

        pthread_mutex_unlock(&cons[conn_id]->con_lock);
    }

    
}

int wait4connect(uint32_t ip, uint16_t port)
{
    struct connection *con = (struct connection *)calloc(1, sizeof(struct connection));
    int conn_id = g_next_conn_id++;

    char buf[MAX_SEGMENT_SIZE];
    struct sockaddr_in client_addr;
    socklen_t client_len = sizeof(client_addr);
    int n;

    while (1) {
        client_len = sizeof(client_addr);
        n = recvfrom(g_listen_sockfd, buf, sizeof(buf), 0,
                     (struct sockaddr *)&client_addr, &client_len);
        if (n > 0) {
            struct poli_tcp_ctrl_hdr *syn = (struct poli_tcp_ctrl_hdr *)buf;
            if (syn->protocol_id == POLI_PROTOCOL_ID && syn->type == TYPE_SYN)
                break;
        }
    }

    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    assert(con->sockfd >= 0);

    struct sockaddr_in bind_addr;
    memset(&bind_addr, 0, sizeof(bind_addr));
    bind_addr.sin_family = AF_INET;
    bind_addr.sin_addr.s_addr = INADDR_ANY;
    bind_addr.sin_port = 0;
    int bret = bind(con->sockfd, (struct sockaddr *)&bind_addr, sizeof(bind_addr));
    assert(bret == 0);

    struct sockaddr_in assigned;
    socklen_t assigned_len = sizeof(assigned);
    getsockname(con->sockfd, (struct sockaddr *)&assigned, &assigned_len);
    uint16_t data_port = assigned.sin_port;

    con->servaddr = client_addr;
    con->conn_id = conn_id;

    char synack_buf[sizeof(struct poli_tcp_ctrl_hdr) + sizeof(uint16_t)];
    struct poli_tcp_ctrl_hdr *sa = (struct poli_tcp_ctrl_hdr *)synack_buf;
    memset(sa, 0, sizeof(struct poli_tcp_ctrl_hdr));
    sa->protocol_id = POLI_PROTOCOL_ID;
    sa->conn_id = (uint8_t)conn_id;
    sa->type = TYPE_SYN_ACK;
    sa->recv_window = (uint16_t)(g_recv_buffer_bytes / MAX_DATA_SIZE);
    memcpy(synack_buf + sizeof(struct poli_tcp_ctrl_hdr),
           &data_port, sizeof(uint16_t));

    struct timeval tv;
    tv.tv_sec = 1;
    tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    while (1) {
        sendto(g_listen_sockfd, synack_buf, sizeof(synack_buf), 0,
               (struct sockaddr *)&client_addr, sizeof(client_addr));

        struct sockaddr_in from;
        socklen_t from_len = sizeof(from);
        n = recvfrom(con->sockfd, buf, sizeof(buf), 0,
                     (struct sockaddr *)&from, &from_len);
        if (n > 0) {
            struct poli_tcp_ctrl_hdr *ack_hdr = (struct poli_tcp_ctrl_hdr *)buf;
            if (ack_hdr->protocol_id == POLI_PROTOCOL_ID &&
                (ack_hdr->type == TYPE_ACK || ack_hdr->type == TYPE_DATA)) {
                break;
            }
        }
    }

    tv.tv_sec = 0;
    tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    con->recv_base = 0;
    con->recv_window_size = g_recv_buffer_bytes / MAX_DATA_SIZE;
    con->app_buf_size = g_recv_buffer_bytes;
    con->app_buffer = (char *)calloc(1, g_recv_buffer_bytes);
    con->app_write_pos = 0;
    con->app_read_pos = 0;
    con->app_data_available = 0;
    con->total_buffered = 0;

    pthread_mutex_init(&con->con_lock, NULL);

    data_fds[fdmax].fd = con->sockfd;    
    data_fds[fdmax].events = POLLIN;    
    
    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);    
    timer_fds[fdmax].events = POLLIN;    
    struct itimerspec spec;     
    spec.it_value.tv_sec = 0;
    spec.it_value.tv_nsec = 200000000L;
    spec.it_interval.tv_sec = 0;
    spec.it_interval.tv_nsec = 200000000L;
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);

    cons.insert({conn_id, con});
    fdmax++;

    DEBUG_PRINT("Connection %d established!\n", conn_id);

    return conn_id;
}

void init_receiver(int recv_buffer_bytes)
{
    g_recv_buffer_bytes = recv_buffer_bytes;

    g_listen_sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    assert(g_listen_sockfd >= 0);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(8032);

    int ret = bind(g_listen_sockfd, (struct sockaddr *)&addr, sizeof(addr));
    assert(ret == 0);

    pthread_t thread1;
    ret = pthread_create( &thread1, NULL, receiver_handler, NULL);
    assert(ret == 0);
}
