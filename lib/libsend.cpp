#include <pthread.h>
#include <cstdlib>
#include <map>
#include <cstdint>
#include "lib.h"
#include "utils.h"
#include "protocol.h"
#include <cassert>
#include <poll.h>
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

static int g_speed = 0;
static int g_delay = 0;

static void send_one_segment(struct connection *con, int seq_num)
{
    int idx = seq_num % SEND_BUFFER_SIZE;
    char segment[MAX_SEGMENT_SIZE];
    struct poli_tcp_data_hdr *hdr = (struct poli_tcp_data_hdr *)segment;

    hdr->protocol_id = POLI_PROTOCOL_ID;
    hdr->conn_id = (uint8_t)con->conn_id;
    hdr->type = TYPE_DATA;
    hdr->seq_num = (uint16_t)seq_num;
    hdr->len = con->send_seg_len[idx];

    memcpy(segment + sizeof(struct poli_tcp_data_hdr),
           con->send_buf[idx], con->send_seg_len[idx]);

    int total_len = sizeof(struct poli_tcp_data_hdr) + con->send_seg_len[idx];
    sendto(con->sockfd, segment, total_len, 0,
           (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));
}

static void try_send_new(struct connection *con)
{
    int eff_win = con->max_window_seq;
    if (con->recv_window_adv < eff_win)
        eff_win = con->recv_window_adv;
    if (eff_win <= 0)
        return;

    while (con->send_inflight_max < con->send_next &&
           (con->send_inflight_max - con->send_base) < eff_win) {
        send_one_segment(con, con->send_inflight_max);
        con->send_inflight_max++;
    }
}

int send_data(int conn_id, char *buffer, int len)
{
    int size = 0;

    pthread_mutex_lock(&cons[conn_id]->con_lock);

    struct connection *con = cons[conn_id];

    while (size < len) {
        int buffered = con->send_next - con->send_base;
        if (buffered >= SEND_BUFFER_SIZE)
            break;

        int idx = con->send_next % SEND_BUFFER_SIZE;
        int chunk = len - size;
        if (chunk > MAX_DATA_SIZE)
            chunk = MAX_DATA_SIZE;

        memcpy(con->send_buf[idx], buffer + size, chunk);
        con->send_seg_len[idx] = (uint16_t)chunk;
        con->send_next++;
        size += chunk;
    }

    try_send_new(con);

    pthread_mutex_unlock(&cons[conn_id]->con_lock);

    return size == 0 ? -1 : size;
}

void *sender_handler(void *arg)
{
    int res = 0;
    char buf[MAX_SEGMENT_SIZE];

    while (1) {

        if (cons.size() == 0) {
            usleep(1000);
            continue;
        }
        int conn_id = -1;
        do {
            res = recv_message_or_timeout(buf, MAX_SEGMENT_SIZE, &conn_id);
        } while(res == -14);

        pthread_mutex_lock(&cons[conn_id]->con_lock);

        struct connection *con = cons[conn_id];

        if (res > 0) {
            struct poli_tcp_ctrl_hdr *ctrl = (struct poli_tcp_ctrl_hdr *)buf;

            if (ctrl->protocol_id == POLI_PROTOCOL_ID && ctrl->type == TYPE_CTRL) {
                int ack_num = ctrl->ack_num;

                if (ack_num > con->send_base)
                    con->send_base = ack_num;

                con->recv_window_adv = ctrl->recv_window;

                try_send_new(con);
            }
        } else if (res == -1) {
            if (con->send_base < con->send_next) {
                int eff_win = con->max_window_seq;
                if (con->recv_window_adv < eff_win)
                    eff_win = con->recv_window_adv;
                if (eff_win < 1) eff_win = 1;

                int end = con->send_base + eff_win;
                if (end > con->send_next)
                    end = con->send_next;

                for (int seq = con->send_base; seq < end; seq++) {
                    send_one_segment(con, seq);
                }

                if (end > con->send_inflight_max)
                    con->send_inflight_max = end;
            }
        }

        pthread_mutex_unlock(&cons[conn_id]->con_lock);
    }
}

int setup_connection(uint32_t ip, uint16_t port)
{
    struct connection *con = (struct connection *)calloc(1, sizeof(struct connection));
    int conn_id = 0;

    con->sockfd = socket(AF_INET, SOCK_DGRAM, 0);
    assert(con->sockfd >= 0);

    memset(&con->servaddr, 0, sizeof(con->servaddr));
    con->servaddr.sin_family = AF_INET;
    con->servaddr.sin_addr.s_addr = ip;
    con->servaddr.sin_port = port;

    struct timeval tv;
    tv.tv_sec = 1;
    tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    struct poli_tcp_ctrl_hdr syn;
    memset(&syn, 0, sizeof(syn));
    syn.protocol_id = POLI_PROTOCOL_ID;
    syn.type = TYPE_SYN;

    char recv_buf[MAX_SEGMENT_SIZE];

    while (1) {
        sendto(con->sockfd, &syn, sizeof(syn), 0,
               (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));

        struct sockaddr_in from;
        socklen_t from_len = sizeof(from);
        int n = recvfrom(con->sockfd, recv_buf, sizeof(recv_buf), 0,
                         (struct sockaddr *)&from, &from_len);

        if (n >= (int)(sizeof(struct poli_tcp_ctrl_hdr) + sizeof(uint16_t))) {
            struct poli_tcp_ctrl_hdr *sa = (struct poli_tcp_ctrl_hdr *)recv_buf;
            if (sa->protocol_id == POLI_PROTOCOL_ID && sa->type == TYPE_SYN_ACK) {
                uint16_t data_port;
                memcpy(&data_port,
                       recv_buf + sizeof(struct poli_tcp_ctrl_hdr),
                       sizeof(uint16_t));

                conn_id = sa->conn_id;
                con->recv_window_adv = sa->recv_window;
                con->servaddr.sin_port = data_port;
                break;
            }
        }
    }

    struct poli_tcp_ctrl_hdr ack;
    memset(&ack, 0, sizeof(ack));
    ack.protocol_id = POLI_PROTOCOL_ID;
    ack.conn_id = (uint8_t)conn_id;
    ack.type = TYPE_ACK;
    sendto(con->sockfd, &ack, sizeof(ack), 0,
           (struct sockaddr *)&con->servaddr, sizeof(con->servaddr));

    tv.tv_sec = 0;
    tv.tv_usec = 0;
    setsockopt(con->sockfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    con->conn_id = conn_id;
    con->send_base = 0;
    con->send_next = 0;
    con->send_inflight_max = 0;

    int bdp = g_speed * g_delay * 250;
    con->max_window_seq = bdp / MAX_DATA_SIZE;
    if (con->max_window_seq < 10) con->max_window_seq = 10;
    if (con->max_window_seq > SEND_BUFFER_SIZE / 2)
        con->max_window_seq = SEND_BUFFER_SIZE / 2;

    pthread_mutex_init(&con->con_lock, NULL);

    data_fds[fdmax].fd = con->sockfd;    
    data_fds[fdmax].events = POLLIN;    
    

    int tms = TIMEOUT_SEND(g_delay);
    timer_fds[fdmax].fd = timerfd_create(CLOCK_REALTIME,  0);    
    timer_fds[fdmax].events = POLLIN;    
    struct itimerspec spec;     
    spec.it_value.tv_sec = 0;
    spec.it_value.tv_nsec = (long)tms * 1000000L;
    spec.it_interval.tv_sec = 0;
    spec.it_interval.tv_nsec = (long)tms * 1000000L;
    timerfd_settime(timer_fds[fdmax].fd, 0, &spec, NULL);

    cons.insert({conn_id, con});
    fdmax++;

    DEBUG_PRINT("Connection %d established! window=%d\n", conn_id, con->max_window_seq);

    return conn_id;
}

void init_sender(int speed, int delay)
{
    g_speed = speed;
    g_delay = delay;

    pthread_t thread1;
    int ret;

    ret = pthread_create( &thread1, NULL, sender_handler, NULL);
    assert(ret == 0);
}
