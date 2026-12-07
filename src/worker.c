
/* תהליך Worker המקבל חיבורים מה-Master ומטפל בבקשות מול הזיכרון המשותף. */
#include <sys/time.h>
#include <limits.h>
#include <stdio.h>
#include <unistd.h>
#include <stdlib.h>
#include <poll.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <signal.h>
#include <string.h>
#include <errno.h>
#include <sys/wait.h>
#include <sys/un.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/signalfd.h>
#include <pthread.h>
#include <stdint.h>
#include <sys/types.h>
#include "pidfile.h"
#include "worker_protocol.h"
#include "unix_socket.h"
#include "shared_memory.h"

#define MAX_CLIENTS 128
#define WORKER_REQUEST_FATAL_SHM_MUTEX (-2)
#define _GNU_SOURCE


typedef struct {
    int fd;

    /* קבלת Header */
    uint8_t header_buffer[KVD_HEADER_SIZE];
    size_t header_received;

    /* Header מפוענח */
    kvd_header_t header;
    int header_complete;

    /* קבלת Payload */
    uint8_t payload[KVD_MAX_PAYLOAD_SIZE];
    size_t payload_received;
    int payload_complete;
        /* שליחת תשובה ללקוח */
    uint8_t output_buffer[KVD_HEADER_SIZE + KVD_MAX_PAYLOAD_SIZE];
    size_t output_length;
    size_t output_sent;
    int output_pending;

} client_connection;

static int process_client_request(
    client_connection *client,
    void *shm_base,
    kv_hash_table *table
);
static int send_connection_closed(int ipc_fd, uint32_t worker_id);
static int send_shm_mutex_fatal(int ipc_fd, uint32_t worker_id);
static int receive_client_payload(client_connection *client);
static int receive_client_fd(int ipc_fd, uint32_t worker_id);
static int send_ready_message(int ipc_fd, uint32_t worker_id);
static void close_received_fds(struct msghdr *msg);
static int receive_client_header(client_connection *client);


/* מאמתת את משאבי ה-Worker ומשרתת במקביל חיבורים שהועברו אליו. */
int main(int argc, char* argv[] ){
    if(argc != 5){
        fprintf(stderr, "Usage: kvd-worker <worker_id> <ipc_fd> <shm_fd> <hash_table_offset>\n");
        return EXIT_FAILURE;
    }

    sigset_t signal_set;

    // יצירת קבוצת Signals ריקה
    if (sigemptyset(&signal_set) == -1) {
        perror("worker: sigemptyset");
        return EXIT_FAILURE;
    }

    // הוספת SIGTERM לקבוצה
    if (sigaddset(&signal_set, SIGTERM) == -1) {
        perror("worker: sigaddset SIGTERM");
        return EXIT_FAILURE;
    }

    // ביטול החסימה של SIGTERM בתהליך ה-Worker
    if (sigprocmask(SIG_UNBLOCK, &signal_set, NULL) == -1) {
        perror("worker: sigprocmask SIG_UNBLOCK");
        return EXIT_FAILURE;
    }

    uint32_t worker_id;
    int ipc_fd;
    int shm_fd;
    uint64_t hash_table_offset;

    char *endptr;

    /* =========================================
       1. Convert worker_id
       ========================================= */

    errno = 0;

    unsigned long parsed_worker_id = strtoul(argv[1], &endptr, 10);

    if (errno == ERANGE ||
        endptr == argv[1] ||
        *endptr != '\0' ||
        argv[1][0] == '-' ||
        parsed_worker_id > UINT32_MAX)
    {
        fprintf(stderr, "Invalid worker_id\n");
        return EXIT_FAILURE;
    }

    worker_id = (uint32_t)parsed_worker_id;


    /* =========================================
       2. Convert ipc_fd
       ========================================= */

    errno = 0;

    long parsed_ipc_fd = strtol(argv[2], &endptr, 10);

    if (errno == ERANGE ||
        endptr == argv[2] ||
        *endptr != '\0' ||
        parsed_ipc_fd < 0 ||
        parsed_ipc_fd > INT_MAX)
    {
        fprintf(stderr, "Invalid ipc_fd\n");
        return EXIT_FAILURE;
    }

    ipc_fd = (int)parsed_ipc_fd;


    /* =========================================
       3. Convert shm_fd
       ========================================= */

    errno = 0;

    long parsed_shm_fd = strtol(argv[3], &endptr, 10);

    if (errno == ERANGE ||
        endptr == argv[3] ||
        *endptr != '\0' ||
        parsed_shm_fd < 0 ||
        parsed_shm_fd > INT_MAX)
    {
        fprintf(stderr, "Invalid shm_fd\n");
        return EXIT_FAILURE;
    }

    shm_fd = (int)parsed_shm_fd;


    /* =========================================
       4. Convert hash_table_offset
       ========================================= */

    errno = 0;

    unsigned long long parsed_offset =
        strtoull(argv[4], &endptr, 10);

    if (errno == ERANGE ||
        endptr == argv[4] ||
        *endptr != '\0' ||
        argv[4][0] == '-' ||
        parsed_offset > UINT64_MAX)
    {
        fprintf(stderr, "Invalid hash_table_offset\n");
        return EXIT_FAILURE;
    }

    hash_table_offset = (uint64_t)parsed_offset;

    //מיפוי השרד ממורי לזיכרון הוירטואלי של העובד 
    void* shm_map = map_shared_memory(shm_fd);
    if(shm_map == MAP_FAILED){
        return EXIT_FAILURE;
    }
    shared_memory_header *header = (shared_memory_header *)shm_map;
    if (header->magic != KVD_MAGIC ||
        header->version != 1 ||
        header->total_size != KVD_SHM_SIZE ||
        header->initialized != 1) {
        munmap(shm_map, KVD_SHM_SIZE);
        fprintf(stderr, "Invalid shared memory header\n");
        return EXIT_FAILURE;
    }
    uint64_t shared_hash_table_offset = header->hash_table_offset;
    if (shared_hash_table_offset == 0 ||
        shared_hash_table_offset != hash_table_offset ||
        shared_hash_table_offset > header->total_size ||
        sizeof(kv_hash_table) > header->total_size - shared_hash_table_offset ||
        shared_hash_table_offset % _Alignof(kv_hash_table) != 0) {
        munmap(shm_map, KVD_SHM_SIZE);
        fprintf(stderr, "Invalid hash_table_offset\n");
        return EXIT_FAILURE;
    }

    kv_hash_table *table = shm_offset_to_ptr(
        shm_map,
        header->total_size,
        shared_hash_table_offset
    );
    if (table == NULL || table->bucket_count != KVD_HASH_BUCKETS) {
        munmap(shm_map, KVD_SHM_SIZE);
        fprintf(stderr, "Invalid shared hash table\n");
        return EXIT_FAILURE;
    }
    
    if (send_ready_message(ipc_fd, worker_id) == -1) {
        munmap(shm_map, KVD_SHM_SIZE);
        return EXIT_FAILURE;
    }

    client_connection clients[MAX_CLIENTS];
    size_t client_count = 0;
    struct pollfd poll_fds[MAX_CLIENTS + 1];
    poll_fds[0].fd = ipc_fd;
    poll_fds[0].events = POLLIN;
    poll_fds[0].revents = 0;
    int fatal_shm_mutex = 0;
    while (1) {

        poll_fds[0].fd = ipc_fd;
        poll_fds[0].events = POLLIN;
        poll_fds[0].revents = 0;

        for (size_t i = 0; i < client_count; i++) {
            poll_fds[i + 1].fd = clients[i].fd;
            poll_fds[i + 1].events =
                clients[i].payload_complete ? 0 : POLLIN;
            poll_fds[i + 1].revents = 0;
        }

        int ready = poll(poll_fds, client_count + 1, -1);

        if (ready == -1) {
            if (errno == EINTR) {
                continue;
            }

            perror("worker: poll");
            break;
        }
        int ipc_failed = 0;
        for (size_t i = 0; i < client_count; i++) {
            if (poll_fds[i + 1].revents & (POLLERR | POLLNVAL)) {
                close(clients[i].fd);

                if (send_connection_closed(ipc_fd, worker_id) == -1) {
                    ipc_failed = 1;
                }

                clients[i].fd = -1;
                continue;
            }
            if (!(poll_fds[i + 1].revents & POLLIN)) {
                if (poll_fds[i + 1].revents & POLLHUP) {
                close(clients[i].fd);

                if (send_connection_closed(ipc_fd, worker_id) == -1) {
                    ipc_failed = 1;
                }

                clients[i].fd = -1;
            }

                continue;
            }

            int result;

            if (!clients[i].header_complete) {

                result = receive_client_header(&clients[i]);

                if (result == 1) {
                    clients[i].header_complete = 1;

                    if (clients[i].header.payload_len == 0) {
                        clients[i].payload_complete = 1;

                        result = process_client_request(
                            &clients[i],
                            shm_map,
                            table
                        );

                        if (result == -1) {
                            close(clients[i].fd);

                            if (send_connection_closed(ipc_fd, worker_id) == -1) {
                                ipc_failed = 1;
                            }

                            clients[i].fd = -1;
                        } else if (result == WORKER_REQUEST_FATAL_SHM_MUTEX) {
                            close(clients[i].fd);
                            clients[i].fd = -1;
                            fatal_shm_mutex = 1;
                            break;
                        } else {
                            clients[i].header_received = 0;
                            clients[i].header_complete = 0;
                            clients[i].payload_received = 0;
                            clients[i].payload_complete = 0;
                        }
                    }
                }
                else if (result == -1) {
                    close(clients[i].fd);

                    if (send_connection_closed(ipc_fd, worker_id) == -1) {
                        ipc_failed = 1;
                    }

                    clients[i].fd = -1;
                }

                continue;
            }

            if (!clients[i].payload_complete) {

                result = receive_client_payload(&clients[i]);

                if (result == 1) {
                    clients[i].payload_complete = 1;

                    result = process_client_request(
                        &clients[i],
                        shm_map,
                        table
                    );

                    if (result == -1) {
                        close(clients[i].fd);

                        if (send_connection_closed(ipc_fd, worker_id) == -1) {
                            ipc_failed = 1;
                        }

                        clients[i].fd = -1;
                    } else if (result == WORKER_REQUEST_FATAL_SHM_MUTEX) {
                        close(clients[i].fd);
                        clients[i].fd = -1;
                        fatal_shm_mutex = 1;
                        break;
                    } else {
                        clients[i].header_received = 0;
                        clients[i].header_complete = 0;
                        clients[i].payload_received = 0;
                        clients[i].payload_complete = 0;
                    }
                }
                else if (result == -1) {
                    close(clients[i].fd);

                    if (send_connection_closed(ipc_fd, worker_id) == -1) {
                        ipc_failed = 1;
                    }

                    clients[i].fd = -1;
                }
            }
        }
        size_t i = 0;

        while (i < client_count) {
            if (clients[i].fd == -1) {
                clients[i] = clients[client_count - 1];
                client_count--;
            } else {
                i++;
            }
        }
        if (fatal_shm_mutex) {
            if (send_shm_mutex_fatal(ipc_fd, worker_id) == -1) {
                perror("worker: send shared-memory mutex failure");
            }
            break;
        }
        if (ipc_failed) {
            break;
        }
        if (poll_fds[0].revents & (POLLERR | POLLNVAL)) {
            fprintf(stderr, "Worker: IPC channel error or closed\n");
            break;
        }
        /* הודעה חדשה מה-Master */
        if (poll_fds[0].revents & POLLIN) {
            int client_fd = receive_client_fd(ipc_fd, worker_id);

            if (client_fd == -1) {
                break;
            }
            struct timeval send_timeout = {
                .tv_sec = 2,
                .tv_usec = 0
            };

            if (setsockopt(client_fd,
                        SOL_SOCKET,
                        SO_SNDTIMEO,
                        &send_timeout,
                        sizeof(send_timeout)) == -1) {

                perror("Worker: setsockopt SO_SNDTIMEO");
                close(client_fd);

                if (send_connection_closed(ipc_fd, worker_id) == -1) {
                    break;
                }

                continue;
            }
            if (client_count < MAX_CLIENTS) {
                clients[client_count].fd = client_fd;
                clients[client_count].header_received = 0;
                clients[client_count].header_complete = 0;
                clients[client_count].payload_complete = 0;
                clients[client_count].payload_received = 0;
                clients[client_count].output_length = 0;
                clients[client_count].output_sent = 0;
                clients[client_count].output_pending = 0;
                client_count++;
            } else {
                close(client_fd);

                if (send_connection_closed(ipc_fd, worker_id) == -1) {
                    break;
                }
            }
        }
    if (poll_fds[0].revents & POLLHUP) {
        fprintf(stderr, "Worker: Master closed IPC channel\n");
        break;
    }

    }
    
    for (size_t i = 0; i < client_count; i++) {
        close(clients[i].fd);
    }

    close(ipc_fd);

    if (fatal_shm_mutex) {
        return WORKER_EXIT_SHM_MUTEX_FATAL;
    }

    munmap(shm_map, KVD_SHM_SIZE);
    return EXIT_SUCCESS;
}

/* מודיעה ל-Master שה-Worker השלים אתחול ומוכן לקבל חיבורים. */
static int send_ready_message(int ipc_fd, uint32_t worker_id)
{
    worker_message ready_msg = {
        .magic = WORKER_PROTOCOL_MAGIC,
        .version = WORKER_PROTOCOL_VERSION,
        .type = WORKER_MSG_READY,
        .worker_id = worker_id,
        .pid = (int32_t)getpid()
    };

    ssize_t sent;

    do {
        sent = send(ipc_fd,
                    &ready_msg,
                    sizeof(ready_msg),
                    MSG_NOSIGNAL);
    } while (sent == -1 && errno == EINTR);

    if (sent == -1) {
        perror("worker: send READY");
        return -1;
    }

    if ((size_t)sent != sizeof(ready_msg)) {
        fprintf(stderr,
                "worker: incomplete READY message: sent %zd of %zu bytes\n",
                sent,
                sizeof(ready_msg));
        errno = EIO;
        return -1;
    }

    return 0;
}

/* מקבלת הודעת IPC ומתאר לקוח, ומוודאת את זהות ההודעה וה-Worker. */
static int receive_client_fd(int ipc_fd, uint32_t worker_id){
    
    worker_message worker_msg;

    struct iovec iov_message;
    iov_message.iov_base = &worker_msg;
    iov_message.iov_len = sizeof(worker_msg);

    struct msghdr msg = {0};
    msg.msg_iov = &iov_message;
    msg.msg_iovlen = 1;

    // הכנת אזור זיכרון לקבלת ה-Control Message
    union {
        struct cmsghdr alignment;
        char buffer[CMSG_SPACE(sizeof(int))];
    } control_buffer;

    // אתחול אזור הזיכרון לאפס
    memset(&control_buffer, 0, sizeof(control_buffer));

    // חיבור אזור הזיכרון ל-msghdr
    msg.msg_control = control_buffer.buffer;
    msg.msg_controllen = sizeof(control_buffer.buffer);

    ssize_t bytes_received;

    do {
        memset(&control_buffer, 0, sizeof(control_buffer));
        msg.msg_controllen = sizeof(control_buffer.buffer);
        msg.msg_flags = 0;

        bytes_received = recvmsg(ipc_fd, &msg, 0);

        if (bytes_received == -1 && errno != EINTR) {
            perror("recvmsg");
            close_received_fds(&msg);
            return -1;
        }

        if (bytes_received == 0) {
            // ה-Master סגר את ערוץ ה-IPC
            close_received_fds(&msg);
            return -1;
        }

    } while (bytes_received == -1 && errno == EINTR);
    if (msg.msg_flags & MSG_TRUNC) {
        fprintf(stderr, "Worker: message data truncated\n");
        close_received_fds(&msg);
        return -1;
    }

    if (msg.msg_flags & MSG_CTRUNC) {
        fprintf(stderr, "Worker: control message truncated\n");
        close_received_fds(&msg);
        return -1;
    }

    if ((size_t)bytes_received != sizeof(worker_message)) {
        fprintf(stderr, "Worker: invalid message size\n");
        close_received_fds(&msg);
        return -1;
    }

    struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg);
    

    if (cmsg == NULL) {
        fprintf(stderr, "Worker: no control message received\n");
        close_received_fds(&msg);
        return -1;
    }

    if (cmsg->cmsg_level != SOL_SOCKET ||
        cmsg->cmsg_type != SCM_RIGHTS ||
        cmsg->cmsg_len != CMSG_LEN(sizeof(int))) {
        fprintf(stderr, "Worker: invalid control message\n");
        close_received_fds(&msg);
        return -1;
    }
    
    if (CMSG_NXTHDR(&msg, cmsg) != NULL) {
        fprintf(stderr, "Worker: unexpected additional control message\n");
        close_received_fds(&msg);
        return -1;
    }
    int client_fd;

    memcpy(&client_fd, CMSG_DATA(cmsg), sizeof(int));
    // בדיקת תקינות תוכן הודעת ה-IPC
    if (worker_msg.magic != WORKER_PROTOCOL_MAGIC ||
        worker_msg.version != WORKER_PROTOCOL_VERSION ||
        worker_msg.type != WORKER_MSG_NEW_CLIENT ||
        worker_msg.worker_id != worker_id) {

        fprintf(stderr, "Worker: invalid IPC message\n");

        close_received_fds(&msg);
        return -1;
    }
    return client_fd;
}

/* סוגרת מתארים שהתקבלו בהודעת בקרה שאינה תקינה או שאינה בשימוש. */
static void close_received_fds(struct msghdr *msg)
{
    struct cmsghdr *cmsg;

    for (cmsg = CMSG_FIRSTHDR(msg);
         cmsg != NULL;
         cmsg = CMSG_NXTHDR(msg, cmsg))
    {
        if (cmsg->cmsg_level != SOL_SOCKET ||
            cmsg->cmsg_type != SCM_RIGHTS)
        {
            continue;
        }

        if (cmsg->cmsg_len < CMSG_LEN(0))
        {
            continue;
        }

        size_t data_len = cmsg->cmsg_len - CMSG_LEN(0);

        size_t fd_count = data_len / sizeof(int);

        int *received_fds = (int *)CMSG_DATA(cmsg);

        for (size_t i = 0; i < fd_count; i++)
        {
            if (close(received_fds[i]) == -1)
            {
                perror("worker: close received fd");
            }
        }
    }
}

/* צוברת ומפענחת את כותרת הבקשה באופן הדרגתי על גבי זרם TCP מקומי. */
static int receive_client_header(client_connection *client)
{
    ssize_t bytes_received;

    do {
        bytes_received = recv(
            client->fd,
            client->header_buffer + client->header_received,
            KVD_HEADER_SIZE - client->header_received,
            0
        );
    } while (bytes_received == -1 && errno == EINTR);

    if (bytes_received == -1) {
        return -1;
    }

    if (bytes_received == 0) {
        return -1;
    }

    client->header_received += (size_t)bytes_received;

    /* עדיין לא התקבל כל ה-Header */
    if (client->header_received < KVD_HEADER_SIZE) {
        return 0;
    }

    /* פענוח ה-Header */
    if (deserialize_header(
            client->header_buffer,
            &client->header
        ) == -1) {
        return -1;
    }

    /* בדיקת תקינות ה-Header */
    if (validate_header(&client->header) == -1) {
        return -1;
    }

    return 1;
}

/* צוברת את גוף הבקשה עד להשלמתו, בלי לחסום טיפול בחיבורים אחרים. */
static int receive_client_payload(client_connection *client)
{
    ssize_t bytes_received;

    /* אין Payload לקבל */
    if (client->header.payload_len == 0) {
        return 1;
    }

    do {
        bytes_received = recv(
            client->fd,
            client->payload + client->payload_received,
            client->header.payload_len - client->payload_received,
            0
        );
    } while (bytes_received == -1 && errno == EINTR);

    if (bytes_received == -1) {
        return -1;
    }

    if (bytes_received == 0) {
        return -1;
    }

    client->payload_received += (size_t)bytes_received;

    /* עדיין לא התקבל כל ה-Payload */
    if (client->payload_received < client->header.payload_len) {
        return 0;
    }

    return 1;
}
/* מפענחת בקשת GET/SET/DEL, מפעילה את פעולת האחסון ושולחת תשובה. */
static int process_client_request(
    client_connection *client,
    void *shm_base,
    kv_hash_table *table
)
{
    if (client == NULL || shm_base == NULL || table == NULL) {
        errno = EINVAL;
        return -1;
    }

    if (!client->header_complete ||
        client->payload_received != client->header.payload_len ||
        client->header.payload_len > sizeof(client->payload)) {
        errno = EINVAL;
        return -1;
    }

    int ret;

    /* =========================
       GET
       ========================= */
    if (client->header.opcode == KVD_OP_GET) {

        char key[KVD_MAX_KEY_SIZE + 1];
        size_t key_len;

        ret = deserialize_key_payload(
            client->payload,
            client->header.payload_len,
            key,
            &key_len,
            sizeof(key)
        );

        if (ret == -1) {
            return send_error_response(
                client->fd,
                client->header.request_id,
                "Invalid GET payload"
            );
        }

        char value_out[KVD_MAX_VALUE_SIZE];
        uint32_t value_len_out = 0;

        ret = kv_get(
            shm_base,
            KVD_SHM_SIZE,
            table,
            key,
            (uint32_t)key_len,
            value_out,
            sizeof(value_out),
            &value_len_out
        );

        if (ret == -1 &&
            (errno == EOWNERDEAD || errno == ENOTRECOVERABLE)) {
            return WORKER_REQUEST_FATAL_SHM_MUTEX;
        }

        if (ret == 1) {
            return send_response(
                client->fd,
                client->header.request_id,
                value_out,
                (size_t)value_len_out
            );
        }

        if (ret == 0) {
            return send_error_response(
                client->fd,
                client->header.request_id,
                "Key not found"
            );
        }

        return send_error_response(
            client->fd,
            client->header.request_id,
            "Internal error"
        );
    }

    /* =========================
       SET
       ========================= */
    if (client->header.opcode == KVD_OP_SET) {

        char key[KVD_MAX_KEY_SIZE + 1];
        char value[KVD_MAX_VALUE_SIZE + 1];

        size_t key_len;
        size_t value_len;

        ret = deserialize_set_payload(
            client->payload,
            client->header.payload_len,
            key,
            &key_len,
            sizeof(key),
            value,
            sizeof(value),
            &value_len
        );

        if (ret == -1) {
            return send_error_response(
                client->fd,
                client->header.request_id,
                "Invalid SET payload"
            );
        }

        ret = kv_set(
            shm_base,
            KVD_SHM_SIZE,
            table,
            key,
            (uint32_t)key_len,
            value,
            (uint32_t)value_len
        );

        if (ret == -1 &&
            (errno == EOWNERDEAD || errno == ENOTRECOVERABLE)) {
            return WORKER_REQUEST_FATAL_SHM_MUTEX;
        }

        if (ret == -1) {
            return send_error_response(
                client->fd,
                client->header.request_id,
                "Failed to store key-value pair"
            );
        }

        return send_status_response(
            client->fd,
            client->header.request_id,
            "SET successful"
        );
    }

    /* =========================
       DEL
       ========================= */
    if (client->header.opcode == KVD_OP_DEL) {

        char key[KVD_MAX_KEY_SIZE + 1];
        size_t key_len;

        ret = deserialize_key_payload(
            client->payload,
            client->header.payload_len,
            key,
            &key_len,
            sizeof(key)
        );

        if (ret == -1) {
            return send_error_response(
                client->fd,
                client->header.request_id,
                "Invalid DEL payload"
            );
        }

        ret = kv_delete(
            shm_base,
            KVD_SHM_SIZE,
            table,
            key,
            (uint32_t)key_len
        );

        if (ret == -1 &&
            (errno == EOWNERDEAD || errno == ENOTRECOVERABLE)) {
            return WORKER_REQUEST_FATAL_SHM_MUTEX;
        }

        if (ret == -1) {
            return send_error_response(
                client->fd,
                client->header.request_id,
                "Internal error"
            );
        }

        if (ret == 0) {
            return send_error_response(
                client->fd,
                client->header.request_id,
                "Key not found"
            );
        }

        return send_status_response(
            client->fd,
            client->header.request_id,
            "DEL successful"
        );
    }
    errno = EPROTO;
    return -1;
}

/* מדווחת ל-Master שה-Worker סיים לטפל בחיבור לקוח. */
static int send_connection_closed(int ipc_fd, uint32_t worker_id)
{
    worker_message msg = {
        .magic = WORKER_PROTOCOL_MAGIC,
        .version = WORKER_PROTOCOL_VERSION,
        .type = WORKER_MSG_CONNECTION_CLOSED,
        .worker_id = worker_id,
        .pid = (int32_t)getpid()
    };

    ssize_t sent;

    do {
        sent = send(
            ipc_fd,
            &msg,
            sizeof(msg),
            MSG_NOSIGNAL
        );
    } while (sent == -1 && errno == EINTR);

    if (sent == -1) {
        perror("worker: send CONNECTION_CLOSED");
        return -1;
    }

    if ((size_t)sent != sizeof(msg)) {
        errno = EIO;
        perror("worker: incomplete CONNECTION_CLOSED message");
        return -1;
    }

    return 0;
}

/* מדווחת ל-Master על כשל בלתי הפיך במיוטקס של הזיכרון המשותף. */
static int send_shm_mutex_fatal(int ipc_fd, uint32_t worker_id)
{
    worker_message msg = {
        .magic = WORKER_PROTOCOL_MAGIC,
        .version = WORKER_PROTOCOL_VERSION,
        .type = WORKER_MSG_SHM_MUTEX_FATAL,
        .worker_id = worker_id,
        .pid = (int32_t)getpid()
    };

    ssize_t sent;

    do {
        sent = send(ipc_fd, &msg, sizeof(msg), MSG_NOSIGNAL);
    } while (sent == -1 && errno == EINTR);

    if (sent == -1) {
        return -1;
    }

    if ((size_t)sent != sizeof(msg)) {
        errno = EIO;
        return -1;
    }

    return 0;
}
