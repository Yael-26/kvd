/* שכבת תקשורת ה-Unix Socket: קבלת בקשות, קידוד פרוטוקול ושליחת תשובות. */
#include "unix_socket.h"

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <arpa/inet.h>
#include <errno.h>
#include <stdio.h>
#include <string.h>

#define KVD_SOCKET_PATH "/tmp/kvd.sock"
#define KVD_LISTEN_BACKLOG 10

/* ------------------------------------------------------------------------- */
/* Server socket                                                             */
/* ------------------------------------------------------------------------- */

/* יוצרת ומקשרת Unix Domain Socket לנתיב הקבוע של השרת. */
int create_server_socket(void)
{
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (fd == -1) {
        perror("socket");
        return -1;
    }

    struct sockaddr_un addr = {0};
    addr.sun_family = AF_UNIX;

    if (sizeof(KVD_SOCKET_PATH) > sizeof(addr.sun_path)) {
        close(fd);
        errno = ENAMETOOLONG;
        return -1;
    }

    memcpy(addr.sun_path, KVD_SOCKET_PATH, sizeof(KVD_SOCKET_PATH));

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) == -1) {
        int saved_errno = errno;
        perror("bind");
        close(fd);
        errno = saved_errno;
        return -1;
    }

    return fd;
}

/* מעבירה את Socket השרת למצב האזנה לחיבורים נכנסים. */
int start_server_listening(int server_fd)
{
    if (listen(server_fd, KVD_LISTEN_BACKLOG) == -1) {
        perror("listen");
        return -1;
    }

    return 0;
}

/* מקבלת חיבור לקוח ומנסה שוב אם הקריאה נקטעה על ידי Signal. */
int accept_client(int server_fd)
{
    int client_fd;

    do {
        client_fd = accept(server_fd, NULL, NULL);
    } while (client_fd == -1 && errno == EINTR);

    if (client_fd == -1) {
        perror("accept");
        return -1;
    }

    return client_fd;
}

/* ------------------------------------------------------------------------- */
/* Reliable byte-stream I/O                                                  */
/* Return values: 1 = complete, 0 = clean EOF, -1 = error/truncated message. */
/* ------------------------------------------------------------------------- */

/* קוראת זרם עד לקבלת כל הבתים, ומבדילה בין EOF נקי להודעה קטועה. */
int recv_all(int fd, void *buffer, size_t length)
{
    if (length > 0 && buffer == NULL) {
        errno = EINVAL;
        return -1;
    }

    size_t total_received = 0;

    while (total_received < length) {
        ssize_t n = recv(
            fd,
            (uint8_t *)buffer + total_received,
            length - total_received,
            0
        );

        if (n == -1) {
            if (errno == EINTR) {
                continue;
            }

            perror("recv");
            return -1;
        }

        if (n == 0) {
            if (total_received == 0) {
                return 0;
            }

            /* EOF באמצע Header או Payload הוא הודעה קטועה, לא EOF נקי. */
            errno = ECONNRESET;
            return -1;
        }

        total_received += (size_t)n;
    }

    return 1;
}

/* שולחת זרם עד להעברת כל הבתים, לרבות טיפול בשליחה חלקית. */
int send_all(int fd, const void *buffer, size_t length)
{
    if (length > 0 && buffer == NULL) {
        errno = EINVAL;
        return -1;
    }

    size_t total_sent = 0;

    while (total_sent < length) {
        ssize_t n = send(
            fd,
            (const uint8_t *)buffer + total_sent,
            length - total_sent,
            MSG_NOSIGNAL
        );

        if (n == -1) {
            if (errno == EINTR) {
                continue;
            }

            perror("send");
            return -1;
        }

        if (n == 0) {
            errno = EPIPE;
            return -1;
        }

        total_sent += (size_t)n;
    }

    return 1;
}

/* ------------------------------------------------------------------------- */
/* Header serialization                                                      */
/* Wire layout: magic[4], opcode[2], request_id[4], payload_len[4] = 14.    */
/* ------------------------------------------------------------------------- */

/* מקודדת שדות כותרת למערך בתים קבוע בסדר הבתים של הרשת. */
int serialize_header(const kvd_header_t *header, uint8_t *buffer)
{
    if (header == NULL || buffer == NULL) {
        errno = EINVAL;
        return -1;
    }

    uint32_t magic = htonl(header->magic);
    uint16_t opcode = htons(header->opcode);
    uint32_t request_id = htonl(header->request_id);
    uint32_t payload_len = htonl(header->payload_len);

    memcpy(buffer, &magic, sizeof(magic));
    memcpy(buffer + 4, &opcode, sizeof(opcode));
    memcpy(buffer + 6, &request_id, sizeof(request_id));
    memcpy(buffer + 10, &payload_len, sizeof(payload_len));

    return 0;
}

/* מפענחת מערך בתים לכותרת לוגית וממירה את סדר הבתים למארח. */
int deserialize_header(const uint8_t *buffer, kvd_header_t *header)
{
    if (buffer == NULL || header == NULL) {
        errno = EINVAL;
        return -1;
    }

    uint32_t magic_net;
    uint16_t opcode_net;
    uint32_t request_id_net;
    uint32_t payload_len_net;

    memcpy(&magic_net, buffer, sizeof(magic_net));
    memcpy(&opcode_net, buffer + 4, sizeof(opcode_net));
    memcpy(&request_id_net, buffer + 6, sizeof(request_id_net));
    memcpy(&payload_len_net, buffer + 10, sizeof(payload_len_net));

    header->magic = ntohl(magic_net);
    header->opcode = ntohs(opcode_net);
    header->request_id = ntohl(request_id_net);
    header->payload_len = ntohl(payload_len_net);

    return 0;
}

/* בודקת מזהה פרוטוקול, סוג פעולה ומגבלות אורך של הכותרת. */
int validate_header(const kvd_header_t *header)
{
    if (header == NULL) {
        errno = EINVAL;
        return -1;
    }

    if (header->magic != KVD_MAGIC) {
        errno = EPROTO;
        return -1;
    }

    if (header->opcode != KVD_OP_SET &&
        header->opcode != KVD_OP_GET &&
        header->opcode != KVD_OP_DEL) {
        errno = EPROTO;
        return -1;
    }

    if (header->payload_len > KVD_MAX_PAYLOAD_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    /* GET ו-DEL מכילים מפתח בלבד; SET מכיל מפתח וערך. */
    if ((header->opcode == KVD_OP_GET || header->opcode == KVD_OP_DEL) &&
        header->payload_len > KVD_MAX_KEY_PAYLOAD_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    if (header->opcode == KVD_OP_SET &&
        header->payload_len > KVD_MAX_SET_PAYLOAD_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    return 0;
}

/* מקבלת כותרת מלאה, מפענחת אותה ומוודאת את תקינותה. */
int receive_header(int client_fd, kvd_header_t *header)
{
    if (header == NULL) {
        errno = EINVAL;
        return -1;
    }

    uint8_t buffer[KVD_HEADER_SIZE];

    int ret = recv_all(client_fd, buffer, sizeof(buffer));
    if (ret != 1) {
        return ret;
    }

    if (deserialize_header(buffer, header) == -1) {
        return -1;
    }

    if (validate_header(header) == -1) {
        return -1;
    }

    return 1;
}

/* מקבלת את גוף ההודעה בהתאם לאורך שאומת בכותרת. */
int receive_payload(
    int client_fd,
    const kvd_header_t *header,
    uint8_t *payload,
    size_t payload_capacity
)
{
    if (header == NULL) {
        errno = EINVAL;
        return -1;
    }

    if (header->payload_len > KVD_MAX_PAYLOAD_SIZE ||
        (size_t)header->payload_len > payload_capacity) {
        errno = EMSGSIZE;
        return -1;
    }

    if (header->payload_len > 0 && payload == NULL) {
        errno = EINVAL;
        return -1;
    }

    return recv_all(client_fd, payload, (size_t)header->payload_len);
}

/* ------------------------------------------------------------------------- */
/* Payload deserialization                                                   */
/* ------------------------------------------------------------------------- */

/* מפענחת Payload של SET ומוודאת שהאורכים תואמים למבנה הנתונים. */
int deserialize_set_payload(
    const uint8_t *payload,
    size_t payload_len,
    char *key,
    size_t *key_len,
    size_t key_capacity,
    char *value,
    size_t value_capacity,
    size_t *value_len
)
{
    if (payload == NULL || key == NULL || key_len == NULL ||
        value == NULL || value_len == NULL) {
        errno = EINVAL;
        return -1;
    }

    if (payload_len < sizeof(uint16_t) ||
        payload_len > KVD_MAX_SET_PAYLOAD_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    size_t offset = 0;

    uint16_t key_len_net;
    memcpy(&key_len_net, payload + offset, sizeof(key_len_net));
    uint16_t decoded_key_len = ntohs(key_len_net);
    offset += sizeof(key_len_net);

    if (decoded_key_len == 0 || decoded_key_len > KVD_MAX_KEY_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    if ((size_t)decoded_key_len > payload_len - offset) {
        errno = EINVAL;
        return -1;
    }

    if (key_capacity < (size_t)decoded_key_len + 1) {
        errno = EMSGSIZE;
        return -1;
    }

    memcpy(key, payload + offset, decoded_key_len);
    key[decoded_key_len] = '\0';
    offset += decoded_key_len;

    if (payload_len - offset < sizeof(uint32_t)) {
        errno = EINVAL;
        return -1;
    }

    uint32_t value_len_net;
    memcpy(&value_len_net, payload + offset, sizeof(value_len_net));
    uint32_t decoded_value_len = ntohl(value_len_net);
    offset += sizeof(value_len_net);

    if (decoded_value_len > KVD_MAX_VALUE_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    if ((size_t)decoded_value_len > payload_len - offset) {
        errno = EINVAL;
        return -1;
    }

    if (value_capacity < (size_t)decoded_value_len + 1) {
        errno = EMSGSIZE;
        return -1;
    }

    if (decoded_value_len > 0) {
        memcpy(value, payload + offset, decoded_value_len);
    }
    value[decoded_value_len] = '\0';
    offset += decoded_value_len;

    if (offset != payload_len) {
        errno = EINVAL;
        return -1;
    }

    *key_len = (size_t)decoded_key_len;
    *value_len = (size_t)decoded_value_len;

    return 0;
}

/* מפענחת Payload של GET או DEL, המכיל אורך מפתח ואת המפתח. */
int deserialize_key_payload(
    const uint8_t *payload,
    size_t payload_len,
    char *key,
    size_t *key_len,
    size_t key_capacity
)
{
    if (payload == NULL || key == NULL || key_len == NULL) {
        errno = EINVAL;
        return -1;
    }

    if (payload_len < sizeof(uint16_t) ||
        payload_len > KVD_MAX_KEY_PAYLOAD_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    size_t offset = 0;

    uint16_t key_len_net;
    memcpy(&key_len_net, payload + offset, sizeof(key_len_net));
    uint16_t decoded_key_len = ntohs(key_len_net);
    offset += sizeof(key_len_net);

    if (decoded_key_len == 0 || decoded_key_len > KVD_MAX_KEY_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    if ((size_t)decoded_key_len > payload_len - offset) {
        errno = EINVAL;
        return -1;
    }

    if (key_capacity < (size_t)decoded_key_len + 1) {
        errno = EMSGSIZE;
        return -1;
    }

    memcpy(key, payload + offset, decoded_key_len);
    key[decoded_key_len] = '\0';
    offset += decoded_key_len;

    if (offset != payload_len) {
        errno = EINVAL;
        return -1;
    }

    *key_len = (size_t)decoded_key_len;
    return 0;
}

/* ------------------------------------------------------------------------- */
/* Response serialization                                                    */
/* ------------------------------------------------------------------------- */

/* מקודדת ערך ואורכו ל-Payload תשובה בפורמט הפרוטוקול. */
int serialize_value_payload(
    const char *value,
    size_t value_len,
    uint8_t *payload,
    size_t payload_capacity,
    size_t *payload_len
)
{
    if ((value == NULL && value_len > 0) ||
        payload == NULL || payload_len == NULL) {
        errno = EINVAL;
        return -1;
    }

    if (value_len > KVD_MAX_VALUE_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    size_t required_size = sizeof(uint32_t) + value_len;
    if (required_size > payload_capacity) {
        errno = EMSGSIZE;
        return -1;
    }

    uint32_t value_len_net = htonl((uint32_t)value_len);
    memcpy(payload, &value_len_net, sizeof(value_len_net));

    if (value_len > 0) {
        memcpy(payload + sizeof(value_len_net), value, value_len);
    }

    *payload_len = required_size;
    return 0;
}

/* שולחת תשובת הצלחה הכוללת ערך ואורך עבור בקשת GET. */
int send_response(
    int client_fd,
    uint32_t request_id,
    const char *value,
    size_t value_len
)
{
    uint8_t payload[KVD_MAX_VALUE_SIZE + sizeof(uint32_t)];
    size_t payload_len;

    if (serialize_value_payload(
            value, value_len, payload, sizeof(payload), &payload_len) == -1) {
        return -1;
    }

    kvd_header_t header = {
        .magic = KVD_MAGIC,
        .opcode = KVD_OP_RESPONSE,
        .request_id = request_id,
        .payload_len = (uint32_t)payload_len
    };

    uint8_t header_buf[KVD_HEADER_SIZE];
    if (serialize_header(&header, header_buf) == -1) {
        return -1;
    }

    if (send_all(client_fd, header_buf, sizeof(header_buf)) != 1) {
        return -1;
    }

    if (send_all(client_fd, payload, payload_len) != 1) {
        return -1;
    }

    return 0;
}

/* שולחת הודעת טקסט עם כותרת תשובה או שגיאה משותפת. */
static int send_text_response(
    int client_fd,
    uint32_t request_id,
    uint16_t opcode,
    const char *message
)
{
    if (message == NULL) {
        errno = EINVAL;
        return -1;
    }

    size_t payload_len = strlen(message);
    if (payload_len > KVD_MAX_PAYLOAD_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    kvd_header_t header = {
        .magic = KVD_MAGIC,
        .opcode = opcode,
        .request_id = request_id,
        .payload_len = (uint32_t)payload_len
    };

    uint8_t header_buf[KVD_HEADER_SIZE];
    if (serialize_header(&header, header_buf) == -1) {
        return -1;
    }

    if (send_all(client_fd, header_buf, sizeof(header_buf)) != 1) {
        return -1;
    }

    if (send_all(client_fd, message, payload_len) != 1) {
        return -1;
    }

    return 0;
}

/* שולחת ללקוח תשובת שגיאה עם מזהה הבקשה המקורי. */
int send_error_response(
    int client_fd,
    uint32_t request_id,
    const char *error_message
)
{
    return send_text_response(
        client_fd, request_id, KVD_OP_ERROR, error_message
    );
}

/* שולחת ללקוח הודעת מצב עבור פעולות ששינו את המאגר. */
int send_status_response(
    int client_fd,
    uint32_t request_id,
    const char *message
)
{
    return send_text_response(
        client_fd, request_id, KVD_OP_RESPONSE, message
    );
}

/* ------------------------------------------------------------------------- */
/* Request dispatcher                                                        */
/* ------------------------------------------------------------------------- */

/* מטפלת בבקשה מלאה מול מאגר הנתונים ושולחת את התוצאה ללקוח. */
int handle_client_request(
    int client_fd,
    void *shm_base,
    kv_hash_table *table
)
{
    if (shm_base == NULL || table == NULL) {
        errno = EINVAL;
        return -1;
    }

    kvd_header_t header;
    int ret = receive_header(client_fd, &header);

    if (ret == -1) {
        return -1;
    }

    if (ret == 0) {
        return 0; /* הלקוח סגר את החיבור לפני שליחת Header חדש. */
    }

    uint8_t payload[KVD_MAX_PAYLOAD_SIZE];

    ret = receive_payload(
        client_fd, &header, payload, sizeof(payload)
    );

    if (ret != 1) {
        return ret;
    }

    if (header.opcode == KVD_OP_GET) {
        char key[KVD_MAX_KEY_SIZE + 1];
        size_t key_len;

        ret = deserialize_key_payload(
            payload,
            header.payload_len,
            key,
            &key_len,
            sizeof(key)
        );

        if (ret == -1) {
            return send_error_response(
                client_fd, header.request_id, "Invalid GET payload"
            ) == -1 ? -1 : 0;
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

        if (ret == 1) {
            return send_response(
                client_fd,
                header.request_id,
                value_out,
                (size_t)value_len_out
            );
        }

        if (ret == 0) {
            return send_error_response(
                client_fd, header.request_id, "Key not found"
            ) == -1 ? -1 : 0;
        }

        return send_error_response(
            client_fd, header.request_id, "Internal error"
        ) == -1 ? -1 : 0;
    }

    if (header.opcode == KVD_OP_SET) {
        char key[KVD_MAX_KEY_SIZE + 1];
        char value[KVD_MAX_VALUE_SIZE + 1];
        size_t key_len;
        size_t value_len;

        ret = deserialize_set_payload(
            payload,
            header.payload_len,
            key,
            &key_len,
            sizeof(key),
            value,
            sizeof(value),
            &value_len
        );

        if (ret == -1) {
            return send_error_response(
                client_fd, header.request_id, "Invalid SET payload"
            ) == -1 ? -1 : 0;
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

        if (ret == -1) {
            return send_error_response(
                client_fd,
                header.request_id,
                "Failed to store key-value pair"
            ) == -1 ? -1 : 0;
        }

        return send_status_response(
            client_fd, header.request_id, "SET successful"
        );
    }

    if (header.opcode == KVD_OP_DEL) {
        char key[KVD_MAX_KEY_SIZE + 1];
        size_t key_len;

        ret = deserialize_key_payload(
            payload,
            header.payload_len,
            key,
            &key_len,
            sizeof(key)
        );

        if (ret == -1) {
            return send_error_response(
                client_fd, header.request_id, "Invalid DEL payload"
            ) == -1 ? -1 : 0;
        }

        ret = kv_delete(
            shm_base,
            KVD_SHM_SIZE,
            table,
            key,
            (uint32_t)key_len
        );

        if (ret == -1) {
            return send_error_response(
                client_fd, header.request_id, "Internal error"
            ) == -1 ? -1 : 0;
        }

        if (ret == 0) {
            return send_error_response(
                client_fd, header.request_id, "Key not found"
            ) == -1 ? -1 : 0;
        }

        return send_status_response(
            client_fd, header.request_id, "DEL successful"
        );
    }

    errno = EPROTO;
    return -1;
}
