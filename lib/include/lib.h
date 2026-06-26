
#pragma once

#include <cstdint>
#include "utils.h"
#include <arpa/inet.h>

/* Maximum segment size, change as you see fit */
#define MAX_DATA_SIZE 512
#define MAX_SEGMENT_SIZE (MAX_DATA_SIZE + sizeof(poli_tcp_data_hdr))

#define MAX_CONNECTIONS 32

/* Buffer sizes */
#define SEND_BUFFER_SIZE 256
#define RECV_WINDOW_MAX 128

/* Protocol control block. Used track different parameters about a connection. 
 * Will need to be extenden to solve the homework with other parameters such as
 * last_ack or status depending on how you implement your protocol. */
struct connection {
    /* common */
    int sockfd; /* socket used for this connection */
    int conn_id; /* connection identifier */
    struct sockaddr_in servaddr; /* used to identify the destination */
    pthread_mutex_t con_lock; /* Used for syncronization with the handler thread and read/send calls.*/

    /* ---- Sender fields ---- */
    int max_window_seq; /* Used to store the max number of packets that can be inflight
                           updated based on BDP */
    char send_buf[SEND_BUFFER_SIZE][MAX_DATA_SIZE]; /* payload data per segment */
    uint16_t send_seg_len[SEND_BUFFER_SIZE]; /* payload length per segment */
    int send_base;          /* first unacked seq_num */
    int send_next;          /* next seq_num to assign (filled by send_data) */
    int send_inflight_max;  /* segments up to here have been transmitted */
    int recv_window_adv;    /* receiver's advertised window */

    /* ---- Receiver fields ---- */
    char recv_seg_buf[RECV_WINDOW_MAX][MAX_DATA_SIZE]; /* buffered out-of-order segments */
    uint16_t recv_seg_len[RECV_WINDOW_MAX]; /* payload length per slot */
    int recv_received[RECV_WINDOW_MAX]; /* 1 if segment in slot is received */
    int recv_base;          /* next expected seq_num */
    int recv_window_size;   /* max window in segments */

    /* Application receive buffer (circular byte buffer) */
    char *app_buffer;
    int app_buf_size;
    int app_write_pos;
    int app_read_pos;
    int app_data_available;
    int total_buffered;     /* total bytes stored (recv_seg_buf + app_buffer) */
};

/* ########## API that we expose to the application ########### */

/* Equivalent of listen. Ran by the server to waits for a connection from a
 * client. Returns a connection id. Blocking untill it receives a connection
 * request */
int wait4connect(uint32_t ip, uint16_t port);
/* Equivalent of connect. Used by the client to connect to a server. */
int setup_connection(uint32_t ip, uint16_t port);
/* Equivalent to recv. Blocking if there is no data to be written in buffer */
int recv_data(int connectionid, char *buffer, int len);
/* Equivalent to send. Used by the client to send a stream of bytes as segments */
int send_data(int conn_id, char *buffer, int len);
/* Used to initialize your protocol on the receiver side. */
void init_receiver(int recv_buffer_bytes);
/* Used to initialize your protocol on the sender side */
void init_sender(int speed, int delay);

/* ######### Internal API used by sender and receiver ########### */
int recv_message_or_timeout(char *buff, size_t len, int *conn_id);
