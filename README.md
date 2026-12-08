# KVD — Multi-Process Key-Value Database

KVD is a multi-process key-value database server written in C for Linux.

It implements a Master-Worker architecture in which a central Master process manages multiple Worker processes, distributes client connections, and monitors Worker health. Workers process client requests and access a shared in-memory database.

The project demonstrates practical Linux systems programming, including process management, inter-process communication (IPC), shared memory, synchronization, file descriptor management, and binary protocol implementation.

## Architecture

KVD consists of three main components: Master, Workers, and Client.

### Master Process

The Master is responsible for managing the server lifecycle and distributing client connections.

Its responsibilities include:

- Running as a daemon.
- Preventing multiple server instances using a PID file and `flock()`.
- Creating and supervising three Worker processes.
- Accepting client connections through a Unix Domain Socket.
- Retrieving local peer credentials using `SO_PEERCRED`.
- Distributing connections using a Least Connections strategy.
- Passing client file descriptors to Workers using `sendmsg()` and `SCM_RIGHTS`.
- Monitoring Worker processes using `signalfd`, `SIGCHLD`, and `waitpid()`.
- Restarting failed Workers according to a bounded restart policy.
- Handling graceful shutdown and resource cleanup.

### Worker Processes

KVD runs three independent Worker processes.

Each Worker:

- Runs as a separate executable launched using `fork()` and `exec()`.
- Communicates with the Master through a dedicated Unix Domain Socket pair.
- Receives client file descriptors from the Master.
- Handles multiple client connections using `poll()`.
- Processes database commands.
- Accesses the shared database through POSIX shared memory.
- Uses a process-shared robust mutex to synchronize database operations.

All Workers operate on the same shared hash table rather than maintaining separate database copies.

### Client

The client connects to the server through a Unix Domain Socket.

It supports three database operations:

| Command | Description |
|---|---|
| `SET` | Store a key-value pair |
| `GET` | Retrieve a value by key |
| `DEL` | Delete a key |

## Request Flow

A typical client request follows this sequence:

1. The Client establishes a connection to the Master through a Unix Domain Socket.
2. The Master accepts the connection.
3. The Master retrieves the client's credentials using `SO_PEERCRED`.
4. The Master selects a Worker using the Least Connections strategy.
5. The Master transfers the client socket file descriptor using `sendmsg()` and `SCM_RIGHTS`.
6. The Worker receives the descriptor through its dedicated IPC channel.
7. The Worker processes the request.
8. The Worker accesses the shared database and performs the requested operation.
9. The Worker sends the response directly to the Client.

The Master-Worker communication channels use `socketpair()` configured with `SOCK_SEQPACKET`.

Client connections use `SOCK_STREAM`.

## Shared Database

All Workers access the same database stored in POSIX shared memory.

The shared-memory region contains:

- A shared-memory header with metadata and allocator state.
- A hash table containing 256 buckets.
- Key-value nodes stored in shared memory.
- Offset-based references instead of absolute pointers.
- A process-shared robust pthread mutex.

### Offset-Based Memory Management

Processes may map the same shared-memory object at different virtual addresses. Therefore, storing ordinary process-local pointers in shared memory would not be safe.

KVD uses offsets relative to the beginning of the shared-memory region.

The shared-memory allocator, `shm_alloc()`, allocates memory from this region and returns a process-local pointer to the allocated location.

The corresponding offset can be stored in shared structures and resolved by another process using its own mapping base address.

The allocator uses a monotonic allocation strategy based on `next_alloc_offset`.

This implementation provides:

- Alignment of allocated objects.
- Bounds checking.
- Overflow protection.
- Offset-based references.
- Shared allocation state across processes.

**Current limitation:** memory allocated for deleted entries is not reclaimed. The allocator does not currently implement a free list or memory reuse.

### Shared Hash Table

The Master initializes the shared hash table during server startup.

It allocates the table in shared memory, initializes its buckets and metadata, and publishes its offset through the shared-memory header.

Workers resolve that offset and access the same table.

Hash table entries use offset-based links, allowing all Workers to traverse the same bucket chains regardless of their virtual mapping addresses.

### Synchronization

Database operations are protected by a process-shared robust pthread mutex.

The implementation uses:

- `PTHREAD_PROCESS_SHARED`
- `PTHREAD_MUTEX_ROBUST`

The robust mutex allows the application to detect when a process terminates while holding the mutex.

KVD handles `EOWNERDEAD` and `ENOTRECOVERABLE` as fatal shared-state errors. Rather than continuing with potentially inconsistent database state, the server follows its fatal shutdown policy.

## Worker Lifecycle Management

The Master supervises Worker processes throughout the server's lifetime.

Worker management includes:

- Starting three Workers during initialization.
- Detecting Worker termination through `signalfd` and `SIGCHLD`.
- Collecting terminated processes using `waitpid()`.
- Restarting Workers that terminate unexpectedly.
- Limiting each Worker slot to five restart attempts.
- Disabling a Worker slot after its restart limit is reached.
- Continuing to serve clients through the remaining active Workers.

The shared database remains available when an ordinary Worker is replaced because the shared-memory region is owned by the Master and is not recreated during a normal Worker restart.

Graceful shutdown terminates active Workers, waits for their termination, and releases server-owned resources.

Fatal shared-memory synchronization errors follow a separate service-wide shutdown path.

## Communication Protocol

KVD implements a binary request/response protocol over a Unix Domain Socket stream connection.

### Message Header

The protocol header has a fixed size of **14 bytes**.

| Field | Type | Size | Description |
|---|---|---:|---|
| `magic` | `uint32_t` | 4 bytes | Protocol identification value |
| `opcode` | `uint16_t` | 2 bytes | Operation or message type |
| `request_id` | `uint32_t` | 4 bytes | Request identifier |
| `payload_len` | `uint32_t` | 4 bytes | Payload length in bytes |
| **Total** | | **14 bytes** | |

The logical C structure is serialized explicitly into a byte buffer. It is not sent directly because compiler padding may make `sizeof(kvd_header_t)` different from the wire header size.

All numeric header fields are encoded using network byte order (Big Endian).

### Supported Operations

| Operation | Opcode | Description |
|---|---:|---|
| `SET` | 1 | Store a key-value pair |
| `GET` | 2 | Retrieve a value by key |
| `DEL` | 3 | Delete a key |
| `RESPONSE` | 4 | Successful response |
| `ERROR` | 5 | Error response |

### Protocol Limits

| Parameter | Maximum |
|---|---:|
| Key size | 128 bytes |
| Value size | 1,024 bytes |
| SET payload | 1,158 bytes |
| GET / DEL payload | 130 bytes |
| Maximum protocol payload | 1,158 bytes |
| Maximum response payload | 1,158 bytes |
| Header size | 14 bytes |

Payload sizes are calculated as follows:

**SET request:**

- 2 bytes for key length.
- Up to 128 bytes for the key.
- 4 bytes for value length.
- Up to 1,024 bytes for the value.

Total: `2 + 128 + 4 + 1024 = 1158 bytes`.

**GET and DEL requests:**

- 2 bytes for key length.
- Up to 128 bytes for the key.

Total: `2 + 128 = 130 bytes`.

The maximum response payload is 1,158 bytes, based on the protocol's response-size definition.

The implementation validates incoming headers and payload lengths before processing requests.

## Linux Systems Programming Concepts

KVD demonstrates practical use of the following Linux mechanisms.

### Process Management

- `fork()`
- `exec()`
- `waitpid()`
- Daemonization
- `setsid()`
- PID files
- `flock()`
- Worker supervision and restart policies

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
- Custom shared-memory allocation
- Process-shared pthread mutexes
- Robust mutexes

### I/O and Event Multiplexing

- File descriptors
- `poll()`
- `send()` and `recv()`
- Partial reads and writes
- Socket error handling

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
├── tests/
│   └── test_shm_alloc.c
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

### Clone and Build

```bash
git clone <repository-url>
cd kvd
make
```

For a clean build:

```bash
make clean
make
```

The build produces three executables:

```text
build/
├── kvd
├── kvd-worker
└── kvd-client
```

### Run Unit Tests

Run the shared-memory allocator tests:

```bash
make test-shm-alloc
```

## Running KVD

Start the server:

```bash
./build/kvd
```

The Master daemon starts and supervises the Worker processes.

Start a client:

```bash
./build/kvd-client
```

Example commands:

```text
SET name Alice
GET name
DEL name
```

The client communicates with the server and displays the corresponding responses.

### Runtime Resources

| Resource | Path |
|---|---|
| Unix Domain Socket | `/tmp/kvd.sock` |
| PID file | `/tmp/kvd.pid` |
| Log file | `/tmp/kvd.log` |
| POSIX shared memory | `/kvd_shared_memory` |

## Testing and Validation

KVD has undergone functional, concurrency, load, and lifecycle testing in a Linux environment.

### Build and Unit Tests

- Clean compilation of all three executables.
- Successful execution of the shared-memory allocator unit tests.
- Validation of allocation bounds, alignment, and failure behavior.

All six allocator test cases passed.

### Functional Integration Tests

- Successful startup of all three Workers.
- Client connection and request processing.
- SET, GET, update, and DEL operations.
- Validation of missing-key responses.
- Invalid protocol header and payload handling.

### Cross-Worker Shared Data

Verified that operations performed through different Workers access the same database:

- SET through Worker 0 and GET through Worker 1.
- SET through Worker 1 and GET through Worker 2.
- DEL through Worker 2 and GET through Worker 0.
- Hash collision handling and bucket-chain integrity.

A shared-memory inspection verified 37 entries across 26 used buckets, with `entry_count` matching the actual number of entries.

### Concurrency and Load Testing

A 12-client workload was distributed across all three Workers, with four clients assigned to each Worker.

The concurrent test suite completed **1,980 operations**, including:

- Concurrent operations on different keys.
- Concurrent updates to the same key.
- Operations on colliding hash keys.
- Mixed SET, GET, and DEL operations.
- Sustained concurrent requests.

An additional sustained workload completed **1,200 operations in approximately 0.211 seconds** in the tested environment. This is an observed test result, not a formal performance benchmark.

A subsequent file-descriptor check confirmed that Master and Worker descriptor counts returned to their original baselines after the workload.

### Lifecycle and Failure Handling

Validation included:

- Graceful Master shutdown.
- Unexpected Worker termination.
- Worker restart behavior.
- Restart-attempt limit enforcement.
- Handling of failed Worker replacement.
- Robust mutex error handling for `EOWNERDEAD` and `ENOTRECOVERABLE`.
- Shared-memory and socket cleanup.

All executed verification groups passed.

## Technologies

| Category | Technologies |
|---|---|
| Language | C |
| Operating System | Linux |
| Build System | GNU Make |
| IPC | Unix Domain Sockets, POSIX Shared Memory, `SCM_RIGHTS` |
| Synchronization | POSIX pthread robust mutexes |
| I/O Multiplexing | `poll()` |
| Process Management | `fork()`, `exec()`, `waitpid()`, `signalfd()` |
| Debugging | GDB, strace, ltrace, Valgrind |

## Project Goals and Future Development

KVD is a hands-on systems programming project focused on understanding how Linux applications manage processes, memory, communication, synchronization, and system resources.

The current implementation provides a local multi-process key-value server with shared in-memory storage, Worker supervision, and concurrent client handling.

Potential future extensions include:

- Persistent storage.
- Snapshot and recovery mechanisms.
- Remote TCP communication.
- Management and monitoring utilities.
- Additional memory management strategies.
- Performance profiling and optimization.

These are future extensions and are not part of the current implementation.