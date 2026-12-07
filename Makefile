CC = gcc

CFLAGS = -Wall -Wextra -Wpedantic -g -O0 -Iinclude

SERVER_TARGET = build/kvd
CLIENT_TARGET = build/kvd-client

SERVER_SRC = src/master.c src/pidfile.c src/shared_memory.c src/unix_socket.c
CLIENT_SRC = src/client.c

WORKER_TARGET = build/kvd-worker
WORKER_SRC = src/worker.c src/shared_memory.c src/unix_socket.c
SHM_ALLOC_TEST_TARGET = build/test-shm-alloc

all: $(SERVER_TARGET) $(CLIENT_TARGET) $(WORKER_TARGET)

$(SERVER_TARGET): $(SERVER_SRC)
	$(CC) $(CFLAGS) $(SERVER_SRC) -o $(SERVER_TARGET) -pthread -lrt

$(CLIENT_TARGET): $(CLIENT_SRC)
	$(CC) $(CFLAGS) $(CLIENT_SRC) -o $(CLIENT_TARGET)

$(WORKER_TARGET): $(WORKER_SRC)
	$(CC) $(CFLAGS) $(WORKER_SRC) -o $(WORKER_TARGET) -pthread -lrt

$(SHM_ALLOC_TEST_TARGET): tests/test_shm_alloc.c src/shared_memory.c include/shared_memory.h | build
	$(CC) $(CFLAGS) tests/test_shm_alloc.c src/shared_memory.c -o $(SHM_ALLOC_TEST_TARGET) -pthread -lrt

test-shm-alloc: $(SHM_ALLOC_TEST_TARGET)
	./$(SHM_ALLOC_TEST_TARGET)

build:
	mkdir -p build

clean:
	rm -f $(SERVER_TARGET) $(CLIENT_TARGET) $(WORKER_TARGET) $(SHM_ALLOC_TEST_TARGET)

.PHONY: all clean test-shm-alloc build
