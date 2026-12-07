/* הצהרות לשכבת Unix Socket, קידוד הודעות וטיפול בבקשות לקוח. */
#ifndef UNIX_SOCKET_H
#define UNIX_SOCKET_H

#include <stddef.h>
#include <stdint.h>

#include "protocol.h"
#include "shared_memory.h"

/* ניהול Socket השרת ופעולות שליחה וקבלה אמינות. */
int create_server_socket(void);
int start_server_listening(int server_fd);
int accept_client(int server_fd);

int recv_all(int fd, void *buffer, size_t length);
int send_all(int fd, const void *buffer, size_t length);

/* קידוד, פענוח ואימות של כותרות ו-Payload בפרוטוקול. */
int serialize_header(const kvd_header_t *header, uint8_t *buffer);
int deserialize_header(const uint8_t *buffer, kvd_header_t *header);
int validate_header(const kvd_header_t *header);
int receive_header(int client_fd, kvd_header_t *header);
int receive_payload(
    int client_fd,
    const kvd_header_t *header,
    uint8_t *payload,
    size_t payload_capacity
);

int deserialize_set_payload(
    const uint8_t *payload,
    size_t payload_len,
    char *key,
    size_t *key_len,
    size_t key_capacity,
    char *value,
    size_t value_capacity,
    size_t *value_len
);

int deserialize_key_payload(
    const uint8_t *payload,
    size_t payload_len,
    char *key,
    size_t *key_len,
    size_t key_capacity
);

int serialize_value_payload(
    const char *value,
    size_t value_len,
    uint8_t *payload,
    size_t payload_capacity,
    size_t *payload_len
);

/* בניית תשובות ללקוח וניתוב בקשתו אל מאגר הנתונים. */
int send_response(
    int client_fd,
    uint32_t request_id,
    const char *value,
    size_t value_len
);

int send_error_response(
    int client_fd,
    uint32_t request_id,
    const char *error_message
);

int send_status_response(
    int client_fd,
    uint32_t request_id,
    const char *message
);

int handle_client_request(
    int client_fd,
    void *shm_base,
    kv_hash_table *table
);

#endif
