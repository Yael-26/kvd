
/* לקוח שורת פקודה המתחבר לשרת KVD, מקודד בקשות ומציג תשובות. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <errno.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/un.h>
#include <sys/socket.h>
#include <stddef.h>

#include "protocol.h"

#define INPUT_BUFFER_SIZE 2048

/* הצהרות של פונקציות העזר */
int send_all(int sock_fd, const void *buffer, size_t length);
int recv_all(int sock_fd, void *buffer, size_t length);
int validate_response_header(uint32_t magic,
                             uint16_t opcode,
                             uint32_t request_id,
                             uint32_t expected_request_id,
                             uint32_t payload_len);
/* יצירת Socket והתחברות לשרת */
int connect_to_server(void);

/* בניית בקשה ושליחתה לשרת */
int send_request(int sock_fd,
                 kvd_opcode_t opcode,
                 const char *key,
                 const char *value,
                 uint32_t *request_id_out);

/* קבלת תשובת השרת */
int receive_response(int sock_fd,
                     kvd_opcode_t request_opcode,
                     uint32_t expected_request_id);

/* פונקציות לטיפול בקלט המשתמש */
static int parse_command(char *input,
                         kvd_opcode_t *opcode,
                         char *key,
                         char *value);

static void print_usage(void);
static void print_menu(void);


/* ============================================================
 *                         MAIN
 * ============================================================ */

/* מנהלת את חיבור הלקוח, קבלת הפקודות ומחזור שליחה וקבלת התשובות. */
int main(void)
{
    int sock_fd;

    char input[INPUT_BUFFER_SIZE];

    char key[KVD_MAX_KEY_SIZE + 1];
    char value[KVD_MAX_VALUE_SIZE + 1];

    kvd_opcode_t opcode;

    /* מזהה הבקשה שנשלחת כרגע */
    uint32_t request_id;

    printf("KVD Client\n");
    printf("==========\n");

    /* יצירת Socket והתחברות לשרת */
    sock_fd = connect_to_server();

    if (sock_fd == -1) {
        perror("connect_to_server");
        return EXIT_FAILURE;
    }

    print_menu();

    /* לולאת העבודה הראשית של הלקוח */
    while (1) {

        printf("\nkvd> ");
        fflush(stdout);

        /* קריאת פקודה מהמשתמש */
        if (fgets(input, sizeof(input), stdin) == NULL) {

            if (feof(stdin)) {
                printf("\nInput closed.\n");
                break;
            }

            perror("fgets");
            continue;
        }

        /* הסרת תו newline */
        input[strcspn(input, "\n")] = '\0';

        /* התעלמות משורה ריקה */
        if (input[0] == '\0') {
            continue;
        }

        /* יציאה מהתוכנית */
        if (strcmp(input, "EXIT") == 0) {
            break;
        }

        /* הצגת התפריט */
        if (strcmp(input, "HELP") == 0) {
            print_menu();
            continue;
        }

        /* איפוס הבאפרים */
        memset(key, 0, sizeof(key));
        memset(value, 0, sizeof(value));

        /* פירוק הפקודה */
        if (parse_command(input, &opcode, key, value) == -1) {
            print_usage();
            continue;
        }

        /*
         * שליחת הבקשה.
         *
         * send_request מקצה Request ID חדש,
         * מכניסה אותו ל-Header ומחזירה אותו אלינו
         * דרך request_id.
         */
        if (send_request(sock_fd, opcode, key, value,
                         &request_id) == -1) {
            perror("send_request");
            break;
        }

        /*
         * קבלת התשובה.
         *
         * מעבירים את מזהה הבקשה המקורי כדי
         * שנוכל לוודא שהתשובה שייכת לבקשה שלנו.
         */
        if (receive_response(sock_fd, opcode,
                             request_id) == -1) {
            perror("receive_response");
            break;
        }
    }

    /* סגירת החיבור */
    if (close(sock_fd) == -1) {
        perror("close");
        return EXIT_FAILURE;
    }

    printf("Client disconnected.\n");

    return EXIT_SUCCESS;
}


/* ============================================================
 *                     PARSE COMMAND
 * ============================================================ */

/* מפרקת פקודת משתמש ומחזירה את הפעולה, המפתח והערך המתאימים. */
static int parse_command(char *input,
                         kvd_opcode_t *opcode,
                         char *key,
                         char *value)
{
    char *command;
    char *key_token;
    char *value_token;
    char *extra_token;

    /* חילוץ הפקודה */
    command = strtok(input, " \t");

    /* חילוץ המפתח */
    key_token = strtok(NULL, " \t");

    if (command == NULL || key_token == NULL) {
        return -1;
    }

    /* בדיקת אורך המפתח */
    if (strlen(key_token) > KVD_MAX_KEY_SIZE) {
        fprintf(stderr, "Error: key is too long.\n");
        return -1;
    }

    /* טיפול ב-SET */
    if (strcmp(command, "SET") == 0) {

        value_token = strtok(NULL, " \t");

        if (value_token == NULL) {
            return -1;
        }

        if (strlen(value_token) > KVD_MAX_VALUE_SIZE) {
            fprintf(stderr, "Error: value is too long.\n");
            return -1;
        }

        extra_token = strtok(NULL, " \t");

        if (extra_token != NULL) {
            return -1;
        }

        *opcode = KVD_OP_SET;

        strcpy(key, key_token);
        strcpy(value, value_token);

        return 0;
    }

    /* טיפול ב-GET */
    if (strcmp(command, "GET") == 0) {

        extra_token = strtok(NULL, " \t");

        if (extra_token != NULL) {
            return -1;
        }

        *opcode = KVD_OP_GET;

        strcpy(key, key_token);

        return 0;
    }

    /* טיפול ב-DEL */
    if (strcmp(command, "DEL") == 0) {

        extra_token = strtok(NULL, " \t");

        if (extra_token != NULL) {
            return -1;
        }

        *opcode = KVD_OP_DEL;

        strcpy(key, key_token);

        return 0;
    }

    return -1;
}


/* ============================================================
 *                       PRINT MENU
 * ============================================================ */

/* מציגה את הפקודות הנתמכות בממשק הלקוח. */
static void print_menu(void)
{
    printf("\nAvailable commands:\n");

    printf("  SET <key> <value>  - Store a value\n");
    printf("  GET <key>          - Retrieve a value\n");
    printf("  DEL <key>          - Delete a key\n");
    printf("  HELP               - Show this menu\n");
    printf("  EXIT               - Disconnect and exit\n");
}


/* מציגה הודעת שימוש לאחר קלט שאינו פקודה תקינה. */
static void print_usage(void)
{
    printf("Invalid command.\n");
    print_menu();
}


/* ============================================================
 *                   CONNECT TO SERVER
 * ============================================================ */

/* יוצרת חיבור Unix Domain Socket לשרת ומחזירה את מתאר החיבור. */
int connect_to_server(void)
{
    int fd = socket(AF_UNIX, SOCK_STREAM, 0);

    if (fd == -1) {
        return -1;
    }

    struct sockaddr_un server_addr = {0};

    server_addr.sun_family = AF_UNIX;

    strcpy(server_addr.sun_path, "/tmp/kvd.sock");

    int con = connect(fd,
                      (struct sockaddr *)&server_addr,
                      sizeof(server_addr));

    if (con == -1) {
        close(fd);
        return -1;
    }

    return fd;
}


/* ============================================================
 *                       SEND REQUEST
 * ============================================================ */

/* בונה Header ו-Payload לפי הפעולה ושולחת אותם לשרת. */
int send_request(int sock_fd,
                 kvd_opcode_t opcode,
                 const char *key,
                 const char *value,
                 uint32_t *request_id_out)
{
    /* מונה סטטי: שומר על ערכו בין קריאות לפונקציה */
    static uint32_t next_request_id = 1;

    /* בדיקת תקינות ה-Socket */
    if (sock_fd < 0) {
        errno = EBADF;
        return -1;
    }

    /* בדיקת מצביע לקבלת מזהה הבקשה */
    if (request_id_out == NULL) {
        errno = EINVAL;
        return -1;
    }

    /* בדיקת המפתח */
    if (key == NULL || key[0] == '\0') {
        errno = EINVAL;
        return -1;
    }

    size_t key_len = strlen(key);

    if (key_len > KVD_MAX_KEY_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    /* בדיקת סוג הפעולה */
    if (opcode != KVD_OP_GET &&
        opcode != KVD_OP_SET &&
        opcode != KVD_OP_DEL) {
        errno = EINVAL;
        return -1;
    }

    /* בדיקת הערך במקרה של SET */
    size_t value_len = 0;

    if (opcode == KVD_OP_SET) {

        if (value == NULL) {
            errno = EINVAL;
            return -1;
        }

        value_len = strlen(value);

        if (value_len > KVD_MAX_VALUE_SIZE) {
            errno = EMSGSIZE;
            return -1;
        }
    }

    /* חישוב גודל ה-Payload */
    size_t payload_len = key_len + 2;

    if (opcode == KVD_OP_SET) {
        payload_len += 4;
        payload_len += value_len;
    }

    if (payload_len > KVD_MAX_PAYLOAD_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    /* הקצאת מזהה ייחודי לבקשה הנוכחית */
    uint32_t request_id = next_request_id;

    /* קידום המונה ודילוג על 0 במקרה של גלישה */
    if (next_request_id == UINT32_MAX) {
        next_request_id = 1;
    } else {
        next_request_id++;
    }

    /* ========================================================
     *                  BUILD PAYLOAD
     * ======================================================== */

    uint8_t payload[KVD_MAX_PAYLOAD_SIZE];

    size_t offset = 0;

    /* הכנסת אורך המפתח */
    uint16_t key_len_net = htons((uint16_t)key_len);

    memcpy(payload + offset,
           &key_len_net,
           sizeof(key_len_net));

    offset += sizeof(key_len_net);

    /* הכנסת המפתח */
    memcpy(payload + offset, key, key_len);

    offset += key_len;

    /* הכנסת אורך הערך ואת הערך במקרה של SET */
    if (opcode == KVD_OP_SET) {

        uint32_t value_len_net = htonl((uint32_t)value_len);

        memcpy(payload + offset,
               &value_len_net,
               sizeof(value_len_net));

        offset += sizeof(value_len_net);

        memcpy(payload + offset, value, value_len);

        offset += value_len;
    }

    /* בדיקה שאורך הנתונים שנבנו תואם לאורך שחישבנו */
    if (offset != payload_len) {
        errno = EINVAL;
        return -1;
    }

    /* ========================================================
     *                   BUILD HEADER
     * ======================================================== */

    uint8_t header_buf[KVD_HEADER_SIZE];

    size_t header_offset = 0;

    /* שדה ראשון: Magic */
    uint32_t magic_net = htonl(KVD_MAGIC);

    memcpy(header_buf + header_offset,
           &magic_net,
           sizeof(magic_net));

    header_offset += sizeof(magic_net);

    /* שדה שני: Opcode */
    uint16_t opcode_net = htons((uint16_t)opcode);

    memcpy(header_buf + header_offset,
           &opcode_net,
           sizeof(opcode_net));

    header_offset += sizeof(opcode_net);

    /* שדה שלישי: Request ID */
    uint32_t request_id_net = htonl(request_id);

    memcpy(header_buf + header_offset,
           &request_id_net,
           sizeof(request_id_net));

    header_offset += sizeof(request_id_net);

    /* שדה רביעי: Payload Length */
    uint32_t payload_len_net = htonl((uint32_t)payload_len);

    memcpy(header_buf + header_offset,
           &payload_len_net,
           sizeof(payload_len_net));

    header_offset += sizeof(payload_len_net);

    /* בדיקה שגודל ה-Header הוא בדיוק 14 בתים */
    if (header_offset != KVD_HEADER_SIZE) {
        errno = EINVAL;
        return -1;
    }

    /* ========================================================
     *                     SEND DATA
     * ======================================================== */

    /* שליחת ה-Header */
    if (send_all(sock_fd, header_buf, KVD_HEADER_SIZE) == -1) {
        return -1;
    }

    /* שליחת ה-Payload */
    if (send_all(sock_fd, payload, payload_len) == -1) {
        return -1;
    }

    /* החזרת מזהה הבקשה ל-main רק לאחר שהשליחה הצליחה */
    *request_id_out = request_id;

    return 0;
}


/* ============================================================
 *                         SEND ALL
 * ============================================================ */

/* שולחת את כל הנתונים, תוך התמודדות עם שליחה חלקית ו-EINTR. */
int send_all(int sock_fd, const void *buffer, size_t length)
{
    /* בדיקת ה-Socket */
    if (sock_fd < 0) {
        errno = EBADF;
        return -1;
    }

    /* בדיקת הבאפר */
    if (buffer == NULL && length > 0) {
        errno = EINVAL;
        return -1;
    }

    size_t total_sent = 0;

    const uint8_t *ptr = (const uint8_t *)buffer;

    /* ממשיכים עד שכל הבתים נשלחו */
    while (total_sent < length) {

        size_t remaining = length - total_sent;

        ssize_t bytes_sent = send(
            sock_fd,
            ptr + total_sent,
            remaining,
            MSG_NOSIGNAL
        );

        if (bytes_sent == -1) {

            /* ניסיון חוזר במקרה של Signal */
            if (errno == EINTR) {
                continue;
            }

            return -1;
        }

        /* לא הצלחנו להתקדם בשליחה */
        if (bytes_sent == 0) {
            errno = EPIPE;
            return -1;
        }

        total_sent += (size_t)bytes_sent;
    }

    return 0;
}


/* ============================================================
 *                         RECV ALL
 * ============================================================ */

/* מקבלת את מספר הבתים המבוקש או מחזירה שגיאה אם החיבור נקטע. */
int recv_all(int sock_fd, void *buffer, size_t length)
{
    /* בדיקת ה-Socket */
    if (sock_fd < 0) {
        errno = EBADF;
        return -1;
    }

    /* בדיקת הבאפר */
    if (buffer == NULL && length > 0) {
        errno = EINVAL;
        return -1;
    }

    /* אין צורך לקרוא אם האורך הוא 0 */
    if (length == 0) {
        return 0;
    }

    size_t total_received = 0;

    uint8_t *ptr = (uint8_t *)buffer;

    /* ממשיכים עד שכל הבתים התקבלו */
    while (total_received < length) {

        size_t remaining = length - total_received;

        ssize_t bytes_received = recv(
            sock_fd,
            ptr + total_received,
            remaining,
            0
        );

        if (bytes_received == -1) {

            /* ניסיון חוזר במקרה של Signal */
            if (errno == EINTR) {
                continue;
            }

            return -1;
        }

        /* הצד השני סגר את החיבור לפני השלמת הקבלה */
        if (bytes_received == 0) {
            errno = ECONNRESET;
            return -1;
        }

        total_received += (size_t)bytes_received;
    }

    return 0;
}


/* ============================================================
 *                     RECEIVE RESPONSE
 * ============================================================ */
/* מקבלת תשובה, מאמתת את הכותרת ומציגה את תוכנה לפי הפעולה. */
int receive_response(int sock_fd,
                     kvd_opcode_t request_opcode,
                     uint32_t expected_request_id)
{
    // בדיקת תקינות Socket
    if (sock_fd < 0) {
        errno = EBADF;
        return -1;
    }

    // קבלת ה-Header
    uint8_t header_buf[KVD_HEADER_SIZE];

    if (recv_all(sock_fd, header_buf, KVD_HEADER_SIZE) == -1) {
        return -1;
    }

    // חילוץ השדות מה-Header
    uint32_t magic_net;
    uint16_t opcode_net;
    uint32_t request_id_net;
    uint32_t payload_len_net;

    memcpy(&magic_net, header_buf, 4);
    memcpy(&opcode_net, header_buf + 4, 2);
    memcpy(&request_id_net, header_buf + 6, 4);
    memcpy(&payload_len_net, header_buf + 10, 4);

    // המרת Network Byte Order ל-Host Byte Order
    uint32_t magic = ntohl(magic_net);
    uint16_t response_opcode = ntohs(opcode_net);
    uint32_t response_request_id = ntohl(request_id_net);
    uint32_t payload_len = ntohl(payload_len_net);

    // אימות תקינות ה-Header
    if (validate_response_header(magic,
                                 response_opcode,
                                 response_request_id,
                                 expected_request_id,
                                 payload_len) == -1) {
        return -1;
    }

    // בדיקת סוג הבקשה המקורית
    if (request_opcode != KVD_OP_GET &&
        request_opcode != KVD_OP_SET &&
        request_opcode != KVD_OP_DEL) {
        errno = EINVAL;
        return -1;
    }

    // הקצאת זיכרון לקבלת ה-Payload
    // מוסיפים בית אחד עבור תו סיום מחרוזת
    uint8_t *payload = malloc((size_t)payload_len + 1);

    if (payload == NULL) {
        return -1;
    }

    // קבלת ה-Payload במלואו
    if (recv_all(sock_fd, payload, payload_len) == -1) {
        free(payload);
        return -1;
    }

    // הוספת תו סיום כדי שנוכל להתייחס לנתונים כאל מחרוזת
    payload[payload_len] = '\0';

    // טיפול בהודעת שגיאה מהשרת
    if (response_opcode == KVD_OP_ERROR) {
        printf("Server error: %s\n", payload);
        free(payload);
        return 0;
    }

    // טיפול בתשובת GET
    if (request_opcode == KVD_OP_GET) {

        // תשובת GET חייבת להכיל לפחות 4 בתים של value_len
        if (payload_len < sizeof(uint32_t)) {
            free(payload);
            errno = EPROTO;
            return -1;
        }

        uint32_t value_len_net;

        memcpy(&value_len_net, payload, sizeof(value_len_net));

        uint32_t value_len = ntohl(value_len_net);

        // בדיקה שאורך הערך תואם לאורך ה-Payload
        if (value_len != payload_len - sizeof(uint32_t)) {
            free(payload);
            errno = EPROTO;
            return -1;
        }

        // הצגת הערך שהתקבל
        printf("Value: %.*s\n", (int)value_len,
               (char *)(payload + sizeof(uint32_t)));
    }

    // טיפול בתשובות SET ו-DEL
    else {
        printf("%s\n", payload);
    }

    // שחרור הזיכרון שהוקצה
    free(payload);

    return 0;
}


/* מאמתת את שדות הכותרת ואת התאמתה לבקשה שנשלחה. */
int validate_response_header(uint32_t magic,
                             uint16_t opcode,
                             uint32_t request_id,
                             uint32_t expected_request_id,
                             uint32_t payload_len)
{
    // בדיקה שה-Magic תואם לפרוטוקול שלנו
    if (magic != KVD_MAGIC) {
        errno = EPROTO;
        return -1;
    }

    // בדיקה שה-Opcode הוא מסוג תשובה או הודעת שגיאה
    if (opcode != KVD_OP_RESPONSE &&
        opcode != KVD_OP_ERROR) {
        errno = EPROTO;
        return -1;
    }

    // בדיקה שמזהה הבקשה בתשובה תואם למזהה ששלחנו
    if (request_id != expected_request_id) {
        errno = EPROTO;
        return -1;
    }

    // בדיקה שאורך ה-Payload אינו חורג מהמגבלה
    if (payload_len > KVD_MAX_RESPONSE_PAYLOAD_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }

    // כל בדיקות התקינות עברו בהצלחה
    return 0;
}

