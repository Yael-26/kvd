/* הגדרות מבנה ההודעות, הפעולות והמגבלות בפרוטוקול הלקוח והשרת. */
#ifndef KVD_PROTOCOL_H
#define KVD_PROTOCOL_H

#include <stdint.h>
#include <arpa/inet.h>  // htonl, htons
#include <string.h>     // memcpy
#include <errno.h>      // EINVAL

/* זיהוי פרוטוקול התקשורת של KVD */
#define KVD_MAGIC 0x4B564431

/* גודל קבוע של כותרת ההודעה בבתים */
#define KVD_HEADER_SIZE 14

/* גדלים מקסימליים של מפתח וערך, בבתים */
#define KVD_MAX_KEY_SIZE 128
#define KVD_MAX_VALUE_SIZE 1024

/*
 * גדלים מקסימליים של Payload:
 *
 * בקשת SET:
 * 2 בתים - אורך המפתח
 * עד 128 בתים - המפתח עצמו
 * 4 בתים - אורך הערך
 * עד 1024 בתים - הערך עצמו
 *
 * סך הכול: 1158 בתים.
 */
#define KVD_MAX_SET_PAYLOAD_SIZE \
    (2 + KVD_MAX_KEY_SIZE + 4 + KVD_MAX_VALUE_SIZE)

/*
 * בקשות GET ו-DEL מכילות רק מפתח:
 * 2 בתים - אורך המפתח
 * עד 128 בתים - המפתח עצמו
 *
 * סך הכול: 130 בתים.
 */
#define KVD_MAX_KEY_PAYLOAD_SIZE \
    (2 + KVD_MAX_KEY_SIZE)

/* גודל ה-Payload המקסימלי האפשרי בפרוטוקול */
#define KVD_MAX_PAYLOAD_SIZE KVD_MAX_SET_PAYLOAD_SIZE

#define KVD_MAX_RESPONSE_PAYLOAD_SIZE \
    ((KVD_MAX_PAYLOAD_SIZE > (sizeof(uint32_t) + KVD_MAX_VALUE_SIZE)) \
        ? KVD_MAX_PAYLOAD_SIZE \
        : (sizeof(uint32_t) + KVD_MAX_VALUE_SIZE))
        
/* סוגי הפעולות הנתמכות בפרוטוקול */
typedef enum {
    KVD_OP_SET = 1,       /* שמירת זוג מפתח-ערך */
    KVD_OP_GET = 2,       /* שליפת ערך לפי מפתח */
    KVD_OP_DEL = 3,       /* מחיקת מפתח */
    KVD_OP_RESPONSE = 4,  /* תשובה מוצלחת מהשרת */
    KVD_OP_ERROR = 5      /* הודעת שגיאה מהשרת */
} kvd_opcode_t;

/*
 * מבנה לוגי של כותרת הודעה.
 *
 * חשוב:
 * אין לשלוח את המבנה הזה ישירות באמצעות send()
 * ואין לקרוא אליו ישירות באמצעות recv().
 *
 * הסיבה:
 * הקומפיילר עשוי להוסיף Padding בין השדות,
 * ולכן sizeof(kvd_header_t) לא בהכרח יהיה 14.
 *
 * יש להמיר את השדות באופן מפורש למערך של 14 בתים
 * באמצעות פונקציות Serialization ו-Deserialization.
 *
 * כל השדות המספריים בפרוטוקול מקודדים ב-Big Endian
 * (סדר הבתים המקובל בפרוטוקולי תקשורת).
 */
typedef struct {
    uint32_t magic;       /* מזהה הפרוטוקול */
    uint16_t opcode;      /* סוג הפעולה */
    uint32_t request_id;  /* מזהה ייחודי של הבקשה */
    uint32_t payload_len; /* אורך ה-Payload בבתים */
} kvd_header_t;

#endif