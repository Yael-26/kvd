/* הגדרת הודעות ה-IPC והטיפוסים המשותפים בין Master ל-Worker. */
#ifndef KVD_WORKER_PROTOCOL_H
#define KVD_WORKER_PROTOCOL_H

#include <stdint.h>

/*
 * פרוטוקול התקשורת הפנימי בין ה-Master ל-Worker.
 * ההודעות נשלחות בערוץ socketpair מסוג SOCK_SEQPACKET.
 */
#define WORKER_PROTOCOL_MAGIC   UINT32_C(0x4B564457)
#define WORKER_PROTOCOL_VERSION UINT32_C(1)

/* סוגי ההודעות בפרוטוקול הפנימי. */
#define WORKER_MSG_READY UINT32_C(1)
#define WORKER_MSG_NEW_CLIENT UINT32_C(2)
#define WORKER_MSG_CONNECTION_CLOSED UINT32_C(3)
#define WORKER_MSG_SHM_MUTEX_FATAL UINT32_C(4)

/* קוד יציאה ייעודי למקרה שבו Worker מזהה כשל קטלני במיוטקס המשותף. */
#define WORKER_EXIT_SHM_MUTEX_FATAL 70
/*
 * הודעה שמדווחת ל-Master על מצב ה-Worker.
 * כל התהליכים רצים על אותה מערכת ולכן המבנה נשלח
 * ישירות בערוץ IPC המקומי, ולא כפרוטוקול רשת.
 */
typedef struct {
    uint32_t magic;
    uint32_t version;
    uint32_t type;
    uint32_t worker_id;
    int32_t pid;
} worker_message;

#endif /* KVD_WORKER_PROTOCOL_H */
