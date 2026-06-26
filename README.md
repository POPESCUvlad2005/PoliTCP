# PoliTCP — Reliable Transport Protocol over UDP

> A custom reliable transport protocol implemented in C++ over UDP, featuring sliding window flow control on both sender and receiver sides.

---

## Overview

This project implements **PoliTCP**, a reliable, ordered, and flow-controlled transport protocol built on top of raw UDP sockets. The goal is to maximize link utilization (bandwidth × delay product) through a full sliding window mechanism, while guaranteeing in-order, duplicate-free delivery of data.

The protocol is modeled after TCP's core mechanisms, but implemented from scratch at the application layer using the POSIX sockets API.

---

## Features

- **Reliable delivery** — all packets are acknowledged; lost packets are retransmitted
- **In-order delivery** — out-of-order segments are buffered and reordered at the receiver
- **Sliding window (sender)** — multiple packets in-flight without waiting for individual ACKs
- **Sliding window (receiver)** — receiver buffers out-of-order segments and advertises its available window
- **Flow control** — sender respects the receiver's advertised window (`recv_window`)
- **BDP-aware window sizing** — sender window is computed based on bandwidth × delay product
- **Multi-client support** — server can handle multiple simultaneous connections
- **Custom protocol header** — compact packed structs for data and control segments

---

## Protocol Design

### Segment Types

| Type       | Value | Description                          |
|------------|-------|--------------------------------------|
| `SYN`      | 1     | Connection initiation                |
| `SYN_ACK`  | 2     | Connection acknowledgement           |
| `ACK`      | 3     | Cumulative acknowledgement           |
| `DATA`     | 4     | Data segment                         |
| `CTRL`     | 5     | Control segment (window advertisement)|

### Header Structures

**Data segment header** (`poli_tcp_data_hdr`):
```
| protocol_id (1B) | conn_id (1B) | type (1B) | seq_num (2B) | len (2B) |
```

**Control segment header** (`poli_tcp_ctrl_hdr`):
```
| protocol_id (1B) | conn_id (1B) | type (1B) | ack_num (2B) | recv_window (2B) |
```

Protocol ID is fixed at `42` (`POLI_PROTOCOL_ID`).

---

## Project Structure

```
homework3-public/
├── client.cpp          # Sender application — reads a file and sends it to the server
├── server.cpp          # Receiver application — accepts connections and writes received data to file(s)
├── Makefile            # Build system
├── lib/
│   ├── include/
│   │   ├── lib.h       # Public API (init, send, recv, connect functions) + connection struct
│   │   ├── protocol.h  # Protocol constants and packed header structs
│   │   └── utils.h     # Internal utilities
│   ├── libsend.cpp     # Sender-side protocol logic (sliding window, retransmission, ACK processing)
│   ├── librecv.cpp     # Receiver-side protocol logic (buffering, reordering, window advertisement)
│   └── libcommon.cpp   # Shared logic (socket I/O, connection management, timeouts)
└── checker/            # Automated test suite
```

---

## API

The library exposes a simple, socket-like API to the application:

```cpp
// Server side — wait for a client to connect
int wait4connect(uint32_t ip, uint16_t port);

// Client side — connect to server
int setup_connection(uint32_t ip, uint16_t port);

// Send a stream of bytes (may be called multiple times)
int send_data(int conn_id, char *buffer, int len);

// Receive a stream of bytes (blocking if no data available)
int recv_data(int conn_id, char *buffer, int len);

// Initialize the sender thread (bandwidth in Mb/s, delay in ms)
void init_sender(int speed, int delay);

// Initialize the receiver thread (receive buffer size in bytes)
void init_receiver(int recv_buffer_bytes);
```

---

## Build

Requirements: `g++`, `make`, Linux environment.

```bash
make        # Build both server and client
make clean  # Remove build artifacts
```

---

## Usage

### Single client

**Terminal 1 — Start the server:**
```bash
./server
```

**Terminal 2 — Start the client (send a file):**
```bash
./client <path/to/file>
```

The server will write the received data to `file.out`.

### Multiple clients

**Terminal 1 — Start the server with N clients:**
```bash
./server <N>
```

**Terminals 2..N+1 — Start each client:**
```bash
./client <path/to/file> [delay_seconds]
```

Each client's file is saved as `file0.out`, `file1.out`, etc.

> **Note:** The client connects to `172.16.0.100:8032` by default. The server listens on `0.0.0.0:8032`.

---

## Configuration

Key constants in `lib/include/lib.h`:

| Constant           | Default | Description                          |
|--------------------|---------|--------------------------------------|
| `MAX_DATA_SIZE`    | 512 B   | Maximum payload per segment          |
| `SEND_BUFFER_SIZE` | 256     | Sender window buffer (in segments)   |
| `RECV_WINDOW_MAX`  | 128     | Receiver window size (in segments)   |
| `MAX_CONNECTIONS`  | 32      | Maximum simultaneous connections     |

In `client.cpp`: `CHUNKSIZE = 1024` (file read chunk size).  
In `server.cpp`: `CHUNKSIZE = 512` (application receive chunk size).

---

## Implementation Notes

- The sender runs a **background thread** that handles retransmissions and ACK processing independently from the application's `send_data` calls.
- The receiver runs a **background thread** that reads incoming UDP datagrams, buffers out-of-order segments, and sends cumulative ACKs with the current window size.
- The sender's window size (`max_window_seq`) is computed from the **bandwidth-delay product (BDP)** passed to `init_sender`.
- A `pthread_mutex_t` per connection (`con_lock`) protects shared state between the application thread and the background handler thread.
- Sequence numbers are 16-bit (`uint16_t`), wrapping around as needed.

---