# KVD — Multi-Process Key-Value Database

KVD is a multi-process key-value database server written in C for Linux.

The project implements a Master-Worker architecture in which a central Master process manages multiple Worker processes, distributes client connections, and monitors Worker health. Workers process client requests and access a shared in-memory database.

KVD is designed as a hands-on Linux systems programming project, demonstrating process management, inter-process communication (IPC), shared memory, synchronization, Unix Domain Sockets, and network protocol implementation.

## Architecture

KVD consists of three main components:

### Master

The Master is the central server process and is responsible for:

- Running as a daemon.
- Preventing multiple server instances using a PID file and `flock()`.
- Creating and managing Worker processes.
- Accepting incoming client connections through a Unix Domain Socket.
- Authenticating local peer credentials using `SO_PEERCRED`.
- Distributing client connections using a Least Connections strategy.
- Passing client file descriptors to Workers using `SCM_RIGHTS`.
- Monitoring Worker processes and restarting failed Workers.
- Handling graceful shutdown and resource cleanup.

### Workers

The server runs three independent Worker processes.

Each Worker:

- Is launched as a separate executable using `fork()` and `exec()`.
- Communicates with the Master through a dedicated Unix Domain Socket pair.
- Receives client file descriptors from the Master.
- Handles multiple client connections using `poll()`.
- Processes database commands.
- Accesses the shared database through POSIX shared memory.
- Uses a process-shared robust mutex to synchronize access to shared data.

### Client

The client connects to the server through a Unix Domain Socket and supports the following commands:

- `SET` — Store a key-value pair.
- `GET` — Retrieve a value by key.
- `DEL` — Delete a key.

## Request Flow

A typical client request follows this sequence:

1. The Client establishes a connection to the Master through a Unix Domain Socket.
2. The Master accepts the connection.
3. The Master retrieves the client's credentials using `SO_PEERCRED`.
4. The Master selects a Worker using the Least Connections strategy.
5. The Master transfers the client socket file descriptor to the selected Worker using `sendmsg()` and `SCM_RIGHTS`.
6. The Worker receives the descriptor through its dedicated IPC channel.
7. The Worker processes the client's request.
8. The Worker accesses the shared database and performs the requested operation.
9. The Worker sends the response directly to the Client.

The Master and Workers communicate through dedicated `socketpair()` channels configured with `SOCK_SEQPACKET`.

## Shared Database

All Workers access the same database stored in POSIX shared memory.

The shared database includes:

- A shared-memory header containing metadata and initialization information.
- A hash table with 256 buckets.
- Key-value entries stored in shared memory.
- An offset-based allocator, allowing processes to reference shared-memory objects independently of their virtual memory addresses.
- A process-shared robust mutex for synchronizing database operations.

The shared-memory design allows all Workers to operate on the same data without maintaining separate database copies.

Because the database is shared between processes, replacing a Worker does not require recreating the database or losing its in-memory contents.

## Worker Lifecycle Management

The Master supervises the Worker processes throughout the server's lifetime.

Worker management includes:

- Starting three Workers during server initialization.
- Detecting Worker termination through `signalfd` and `SIGCHLD`.
- Collecting terminated processes using `waitpid()`.
- Restarting Workers that terminate unexpectedly.
- Limiting each Worker slot to five restart attempts.
- Disabling a Worker slot after its restart limit is reached.
- Continuing to serve clients through the remaining active Workers.

The Master also supports graceful shutdown, during which it terminates the Workers and releases the resources owned by the server.

## Communication Protocol

KVD uses a binary request/response protocol over a Unix Domain Socket stream connection.

The protocol header contains:

| Field | Type | Description |
|---|---|---|
| `magic` | `uint32_t` | Protocol identification value |
| `opcode` | `uint16_t` | Operation or message type |
| `request_id` | `uint32_t` | Request identifier |
| `payload_len` | `uint32_t` | Payload length |

The header is serialized using network byte order.

Supported database operations:

| Operation | Opcode | Description |
|---|---:|---|
| `SET` | 1 | Store a key-value pair |
| `GET` | 2 | Retrieve a value |
| `DEL` | 3 | Delete a key |
| `RESPONSE` | 4 | Successful response |
| `ERROR` | 5 | Error response |

Protocol limits:

- Maximum key size: 256 bytes.
- Maximum value size: 4096 bytes.
- Maximum payload size: 4358 bytes.

The implementation validates incoming headers and payload lengths before processing requests.

## Key Linux Systems Programming Concepts

The project demonstrates practical use of the following Linux mechanisms:

### Process Management

- `fork()`
- `exec()`
- `waitpid()`
- Daemonization
- `setsid()`
- PID files
- `flock()`
- Worker supervision and restart

### Signals and Event Handling

- Signal masks
- `sigprocmask()`
- `signalfd()`
- `SIGTERM`
- `SIGCHLD`
- Graceful shutdown

### Inter-Process Communication

- Unix Domain Sockets
- `socketpair()`
- `SOCK_SEQPACKET`
- `SOCK_STREAM`
- `sendmsg()` and `recvmsg()`
- `SCM_RIGHTS`
- `SO_PEERCRED`

### Shared Memory and Synchronization

- `shm_open()`
- `ftruncate()`
- `mmap()`
- POSIX shared memory
- Offset-based memory references
- Process-shared pthread mutexes
- Robust mutexes

### I/O and Event Multiplexing

- File descriptors
- `poll()`
- `send()` and `recv()`
- Handling partial reads and writes
- Socket timeouts

## Project Structure

```text
kvd/
├── include/
│   ├── pidfile.h
│   ├── protocol.h
│   ├── shared_memory.h
│   ├── unix_socket.h
│   └── worker_protocol.h
│
├── src/
│   ├── client.c
│   ├── master.c
│   ├── pidfile.c
│   ├── shared_memory.c
│   ├── unix_socket.c
│   └── worker.c
│
├── build/
├── Makefile
├── README.md
└── .gitignore
```

## Build

### Requirements

- Linux
- GCC
- GNU Make
- POSIX threads
- Linux development headers

### Compile

Clone the repository and build the project:

```bash
git clone <repository-url>
cd kvd
make
```

To perform a clean build:

```bash
make clean
make -j1
```

The build produces three executables:

```text
build/
├── kvd
├── kvd-worker
└── kvd-client
```

## Running

Start the server:

```bash
./build/kvd
```

The Master runs as a daemon and starts the Worker processes.

The server uses the following runtime paths:

| Resource | Path |
|---|---|
| Unix Domain Socket | `/tmp/kvd.sock` |
| PID file | `/tmp/kvd.pid` |
| Log file | `/tmp/kvd.log` |
| Shared memory object | `/kvd_shared_memory` |

Start a client:

```bash
./build/kvd-client
```

The client supports the following operations:

```text
SET name Alice
GET name
DEL name
```

The client communicates with the server and displays the corresponding responses.

## Testing and Validation

The implementation has been manually tested in a Linux environment.

Validation has included:

- Clean compilation of all executables.
- Starting and shutting down the Master and Workers.
- Handling multiple client connections.
- Verifying Least Connections distribution.
- Verifying SET, GET, and DEL operations.
- Verifying shared database access across different Workers.
- Simulating unexpected Worker termination.
- Verifying Worker restart behavior.
- Verifying the restart-attempt limit.
- Verifying that shared data remains available after Worker replacement.
- Verifying graceful shutdown and cleanup of runtime resources.

## Technologies

- **Language:** C
- **Operating System:** Linux
- **Build System:** GNU Make
- **IPC:** Unix Domain Sockets, POSIX Shared Memory, `SCM_RIGHTS`
- **Synchronization:** POSIX pthread mutexes
- **I/O Multiplexing:** `poll()`
- **Process Management:** `fork()`, `exec()`, `waitpid()`, `signalfd()`
- **Debugging Tools:** GDB, strace, ltrace, Valgrind

## Project Goals

KVD is an ongoing systems programming project focused on understanding how Linux applications manage processes, memory, communication, synchronization, and system resources.

The current implementation focuses on a local multi-process server. Future development may extend the system with persistent storage, snapshots, remote TCP communication, management utilities, and additional monitoring capabilities.