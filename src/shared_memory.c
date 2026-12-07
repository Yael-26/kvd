/* הקצאה, ניהול וגישה לטבלת מפתח-ערך בזיכרון משותף בין תהליכים. */
#include "shared_memory.h"
#include <string.h>
#include <sys/mman.h>
#include <errno.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdio.h>
#include <stdint.h>
#include <stddef.h>
#include <pthread.h>

/* יוצרת אובייקט זיכרון משותף בגודל הקבוע של מאגר KVD. */
int create_shared_memory(void)
{
    int fd = shm_open("/kvd_shared_memory", O_CREAT | O_EXCL | O_RDWR, 0600);
    if(fd == -1){
        perror("shm_open");
        return -1;
    }
    if(ftruncate(fd, KVD_SHM_SIZE) == -1){
        int saved_errno = errno;
        close(fd);
        errno = saved_errno;
        perror("ftruncate");
        return -1;
    }
    return fd;
}

/* ממפה את אובייקט הזיכרון המשותף למרחב הכתובות של התהליך. */
void *map_shared_memory(int fd){
    void* ptr = mmap(NULL, KVD_SHM_SIZE, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if(ptr == MAP_FAILED){
        perror("mmap");
        return MAP_FAILED;
    }
    return ptr;
}
/* מאתחלת כותרת, מקצה ראשונית ומיוטקס תהליכי חסין בזיכרון המשותף. */
int initialize_shared_memory(void *ptr){
    if (ptr == NULL || ptr == MAP_FAILED) {
        errno = EINVAL;
        return -1;
    }
    shared_memory_header *header = (shared_memory_header *)ptr;
    header->initialized = 0;
    header->magic = KVD_MAGIC;
    header->version= 1;
    header->total_size = KVD_SHM_SIZE;
    uint64_t offset = sizeof(shared_memory_header);
    size_t alignment = _Alignof(max_align_t);
    size_t remainder = offset % alignment;

    if (remainder != 0) {
        offset += alignment - remainder;
    }
    if (offset >= KVD_SHM_SIZE) {
        errno = ENOMEM;
        return -1;
    }
    header->next_alloc_offset = offset;
    header->hash_table_offset = 0;
        
    pthread_mutexattr_t attr;
    int ret = pthread_mutexattr_init(&attr);
    if (ret != 0) {
        errno = ret;
        return -1;
    }
    ret = pthread_mutexattr_setrobust(&attr, PTHREAD_MUTEX_ROBUST);
    if (ret != 0) {
        pthread_mutexattr_destroy(&attr);
        errno = ret;
        return -1;
    }
    ret = pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
    if (ret != 0) {
        pthread_mutexattr_destroy(&attr);
        errno = ret;
        return -1;
    }
    ret = pthread_mutex_init(&header->shm_mutex, &attr);
    if (ret != 0) {
        pthread_mutexattr_destroy(&attr);
        errno = ret;
        return -1;
    }
    ret = pthread_mutexattr_destroy(&attr);
    if (ret != 0) {
        int saved_error = ret;

        pthread_mutex_destroy(&header->shm_mutex);

        errno = saved_error;
        return -1;
    }

    
    header->initialized = 1;
    return 0;
}


/* ממירה Offset יחסי למאגר למצביע לאחר בדיקת גבולות. */
void *shm_offset_to_ptr(void *base, size_t shm_size, uint64_t offset)
{
    if (base == NULL || base == MAP_FAILED) {
        errno = EINVAL;
        return NULL;
    }

    if (offset >= shm_size) {
        errno = EINVAL;
        return NULL;
    }

    return (char *)base + offset;
}


/* ממירה מצביע בתוך המאגר ל-Offset שניתן לשתף בין תהליכים. */
int shm_ptr_to_offset(void *base,
                      size_t shm_size,
                      const void *ptr,
                      uint64_t *offset)
{
    if (base == NULL || base == MAP_FAILED ||
        ptr == NULL || ptr == MAP_FAILED ||
        offset == NULL) {
        errno = EINVAL;
        return -1;
    }

    uintptr_t base_addr = (uintptr_t)base;
    uintptr_t ptr_addr = (uintptr_t)ptr;

    if (base_addr > UINTPTR_MAX - shm_size) {
        errno = EOVERFLOW;
        return -1;
    }

    uintptr_t end_addr = base_addr + shm_size;

    if (ptr_addr < base_addr || ptr_addr >= end_addr) {
        errno = EINVAL;
        return -1;
    }

    *offset = (uint64_t)(ptr_addr - base_addr);

    return 0;
}


/* מקצה אזור מתוך המאגר ומעדכנת Offset מיושר בכותרת המשותפת. */
void *shm_alloc(void *base, size_t shm_size, size_t size)
{
    if (base == NULL || base == MAP_FAILED || size == 0) {
        errno = EINVAL;
        return NULL;
    }

    if (shm_size < sizeof(shared_memory_header)) {
        errno = EINVAL;
        return NULL;
    }

    shared_memory_header *header = (shared_memory_header *)base;
    size_t alignment = _Alignof(max_align_t);

    if (header->total_size != shm_size) {
        errno = EINVAL;
        return NULL;
    }

    size_t minimum_offset = sizeof(shared_memory_header);
    size_t remainder = minimum_offset % alignment;
    if (remainder != 0) {
        size_t padding = alignment - remainder;
        if (minimum_offset > SIZE_MAX - padding) {
            errno = EOVERFLOW;
            return NULL;
        }
        minimum_offset += padding;
    }

    uint64_t allocation_offset = header->next_alloc_offset;
    if (allocation_offset < minimum_offset || allocation_offset > shm_size) {
        errno = EINVAL;
        return NULL;
    }
    if (allocation_offset > UINT64_MAX - (alignment - 1)) {
        errno = EOVERFLOW;
        return NULL;
    }
    uint64_t alignment_mask = (uint64_t)(alignment - 1);
    uint64_t alignas_allocation_offset =
        (allocation_offset + alignment - 1) & ~alignment_mask;
    if (alignas_allocation_offset > shm_size ||
        size > shm_size - alignas_allocation_offset) {
        errno = ENOMEM;
        return NULL;
    }

    void *allocation = shm_offset_to_ptr(
        base,
        shm_size,
        alignas_allocation_offset
    );
    if (allocation == NULL) {
        return NULL;
    }

    header->next_alloc_offset = alignas_allocation_offset + size;

    return allocation;
}

/* מקצה ומאתחלת טבלת גיבוב, ומחזירה את מיקומה כ-Offset משותף. */
kv_hash_table *create_hash_table(
    void *base,
    size_t shm_size,
    uint64_t *table_offset
) {
    if (base == NULL || base == MAP_FAILED || table_offset == NULL) {
        errno = EINVAL;
        return NULL;
    }

    kv_hash_table *table = shm_alloc(base, shm_size, sizeof(kv_hash_table));

    if (table == NULL) {
        return NULL;
    }
    //לאפס את כל איזור הזיכרון הזה
    memset(table, 0, sizeof(kv_hash_table));

    table->bucket_count = KVD_HASH_BUCKETS;
    table->entry_count = 0;

    if (shm_ptr_to_offset(
            base,
            shm_size,
            table,
            table_offset
        ) == -1) {
        return NULL;
    }

    return table;
}


/* מחשבת גיבוב וממפה אותו לאחד ה-Buckets בטבלת הגיבוב. */
uint32_t hash_key(const char *key, uint32_t key_len)
{
    uint32_t hash = 2166136261u;

    for (uint32_t i = 0; i < key_len; i++) {
        hash ^= (unsigned char)key[i];
        hash *= 16777619u;
    }

    return hash % KVD_HASH_BUCKETS;
}

/* נועלת את המיוטקס המשותף ומחזירה בנפרד מצבי התאוששות של נעילה חסינה. */
int lock_shared_memory(shared_memory_header *header)
{
    if (header == NULL) {
        errno = EINVAL;
        return -1;
    }

    int ret = pthread_mutex_lock(&header->shm_mutex);

    if (ret == 0) {
        return 0;
    }

    if (ret == EOWNERDEAD) {
        return EOWNERDEAD;
    }

    if (ret == ENOTRECOVERABLE) {
        return ENOTRECOVERABLE;
    }

    errno = ret;
    return -1;
}
/* מוסיפה או מעדכנת רשומה; הפונקציה מניחה שהנעילה כבר מוחזקת. */
int kv_set_unlocked(
    void *base,
    size_t shm_size,
    kv_hash_table *table,
    const char *key,
    uint32_t key_len,
    const char *value,
    uint32_t value_len
)
{
    // חישוב האינדקס של ה-Bucket המתאים למפתח
    uint32_t bucket_index = hash_key(key, key_len);

    // קבלת ה-Offset של ה-Node הראשון בשרשרת
    uint64_t current_offset = table->buckets[bucket_index];

    // מעבר על השרשרת וחיפוש מפתח קיים
    while (current_offset != 0) {

        // בדיקה שה-Node נמצא במלואו בתוך ה-Shared Memory
        if (current_offset > shm_size ||
            sizeof(kv_node) > shm_size - current_offset) {

            errno = EINVAL;
            return -1;
        }

        // שחזור Pointer מתוך ה-Offset
        kv_node *node = shm_offset_to_ptr(
            base,
            shm_size,
            current_offset
        );

        if (node == NULL) {
            errno = EINVAL;
            return -1;
        }

        // בדיקת תקינות אורכי המפתח והערך
        if (node->key_len > KVD_MAX_KEY_SIZE ||
            node->value_len > KVD_MAX_VALUE_SIZE) {

            errno = EINVAL;
            return -1;
        }

        // בדיקה האם מצאנו את המפתח המבוקש
        if (node->key_len == key_len &&
            memcmp(node->key, key, key_len) == 0) {

            // המפתח קיים: מעדכנים רק את הערך
            if (value_len > 0) {
                memcpy(node->value, value, value_len);
            }

            node->value_len = value_len;

            // הצלחה: הרשומה עודכנה
            return 0;
        }

        // מעבר ל-Node הבא בשרשרת
        current_offset = node->next_offset;
    }

    // המפתח לא נמצא:
    // מקצים Node חדש בתוך ה-Shared Memory
    kv_node *new_node = shm_alloc(
        base,
        shm_size,
        sizeof(kv_node)
    );

    if (new_node == NULL) {
        return -1;
    }

    // איפוס המבנה החדש
    memset(new_node, 0, sizeof(kv_node));

    // העתקת המפתח והערך ל-Node
    memcpy(new_node->key, key, key_len);

    if (value_len > 0) {
        memcpy(new_node->value, value, value_len);
    }

    new_node->key_len = key_len;
    new_node->value_len = value_len;

    // הכנסת ה-Node החדש לראש השרשרת:
    // ה-Node החדש יצביע לראש השרשרת הקודם
    new_node->next_offset = table->buckets[bucket_index];

    // המרת ה-Pointer של ה-Node ל-Offset
    uint64_t new_node_offset;

    if (shm_ptr_to_offset(
            base,
            shm_size,
            new_node,
            &new_node_offset
        ) == -1) {

        return -1;
    }

    // עדכון ה-Bucket כך שיצביע ל-Node החדש
    table->buckets[bucket_index] = new_node_offset;

    // הגדלת מספר הרשומות בטבלה
    table->entry_count++;
    
    // הצלחה: נוספה רשומה חדשה
    return 0;
}
/* עוטפת כתיבה לטבלה בנעילת המיוטקס המשותף. */
int kv_set(
    void *base,
    size_t shm_size,
    kv_hash_table *table,
    const char *key,
    uint32_t key_len,
    const char *value,
    uint32_t value_len
)
{
    // בדיקת תקינות הפרמטרים
    if (base == NULL || base == MAP_FAILED ||
        table == NULL || key == NULL ||
        (value == NULL && value_len > 0) ||
        key_len == 0 ||
        key_len > KVD_MAX_KEY_SIZE ||
        value_len > KVD_MAX_VALUE_SIZE ||
        table->bucket_count != KVD_HASH_BUCKETS) {

        errno = EINVAL;
        return -1;
    }
    shared_memory_header* header = (shared_memory_header*)base;
    
    int ret = lock_shared_memory(header);

    if (ret == EOWNERDEAD) {
        errno = EOWNERDEAD;
        return -1;
    }

    if (ret == ENOTRECOVERABLE) {
        errno = ENOTRECOVERABLE;
        return -1;
    }

    if (ret == -1) {
        return -1;
    }
    int set_res = kv_set_unlocked(
        base,
        shm_size,
        table,
        key,
        key_len,
        value,
        value_len
    );
    ret = pthread_mutex_unlock(&header->shm_mutex);
    if(ret != 0){
        errno = ret;
        return -1;
    }
    return set_res;
}

/* מחפשת מפתח ומעתיקה את ערכו; הפונקציה מניחה שהנעילה כבר מוחזקת. */
int kv_get_unlocked(
    void *base,
    size_t shm_size,
    kv_hash_table *table,
    const char *key,
    uint32_t key_len,
    char *value_out,
    uint32_t value_capacity,
    uint32_t *value_len_out
)
{
    
    // אתחול אורך התוצאה
    *value_len_out = 0;

    // חישוב ה-Bucket של המפתח
    uint32_t bucket_index = hash_key(key, key_len);

    // קבלת ה-Offset של ראש השרשרת
    uint64_t current_offset = table->buckets[bucket_index];

    // מעבר על השרשרת
    while (current_offset != 0) {

        // בדיקה שה-Node נמצא במלואו בתוך הזיכרון
        if (current_offset > shm_size ||
            sizeof(kv_node) > shm_size - current_offset) {

            errno = EINVAL;
            return -1;
        }

        // שחזור Pointer מתוך ה-Offset
        kv_node *node = shm_offset_to_ptr(
            base,
            shm_size,
            current_offset
        );

        if (node == NULL) {
            errno = EINVAL;
            return -1;
        }

        // בדיקת תקינות אורכי השדות
        if (node->key_len > KVD_MAX_KEY_SIZE ||
            node->value_len > KVD_MAX_VALUE_SIZE) {

            errno = EINVAL;
            return -1;
        }

        // בדיקה האם המפתח הנוכחי הוא המפתח המבוקש
        if (node->key_len == key_len &&
            memcmp(node->key, key, key_len) == 0) {

            // בדיקה האם ה-Buffer של הקורא מספיק גדול
            if (node->value_len > value_capacity) {
                *value_len_out = node->value_len;
                errno = ENOBUFS;
                return -1;
            }

            // העתקת הערך מה-Shared Memory ל-Buffer של הקורא
            if (node->value_len > 0) {
                memcpy(
                    value_out,
                    node->value,
                    node->value_len
                );
            }

            // החזרת אורך הערך שנמצא
            *value_len_out = node->value_len;

            // המפתח נמצא
            return 1;
        }

        // מעבר ל-Node הבא
        current_offset = node->next_offset;
    }

    // הגענו לסוף השרשרת ולא מצאנו את המפתח
    return 0;
}
/* עוטפת חיפוש בטבלה בנעילת המיוטקס המשותף. */
int kv_get(
    void *base,
    size_t shm_size,
    kv_hash_table *table,
    const char *key,
    uint32_t key_len,
    char *value_out,
    uint32_t value_capacity,
    uint32_t *value_len_out
)
{
    // בדיקת תקינות הפרמטרים
    if (base == NULL || base == MAP_FAILED ||
        table == NULL || key == NULL ||
        value_out == NULL || value_len_out == NULL ||
        key_len == 0 ||
        key_len > KVD_MAX_KEY_SIZE ||
        table->bucket_count != KVD_HASH_BUCKETS) {

        errno = EINVAL;
        return -1;
    }
    shared_memory_header* header = (shared_memory_header*)base;
    
    int ret = lock_shared_memory(header);

    if (ret == EOWNERDEAD) {
        errno = EOWNERDEAD;
        return -1;
    }
    if (ret == ENOTRECOVERABLE) {
        errno = ENOTRECOVERABLE;
        return -1;
    }
    if (ret == -1) {
        return -1;
    }
    int get_res = kv_get_unlocked(
        base,
        shm_size,
        table,
        key,
        key_len,
        value_out,
        value_capacity,
        value_len_out
    );
    ret = pthread_mutex_unlock(&header->shm_mutex);
    if(ret != 0){
        errno = ret;
        return -1;
    }
    return get_res;
}

/* מסירה מפתח משרשרת ה-Bucket; הפונקציה מניחה שהנעילה כבר מוחזקת. */
int kv_delete_unlocked(
    void *base,
    size_t shm_size,
    kv_hash_table *table,
    const char *key,
    uint32_t key_len
)
{
    
    // חישוב ה-Bucket של המפתח
    uint32_t bucket_index = hash_key(key, key_len);

    // שמירת ה-Offset של ראש השרשרת
    uint64_t current_offset = table->buckets[bucket_index];

    // שמירת ה-Node הקודם.
    // NULL מציין שאנחנו עדיין בראש השרשרת
    kv_node *previous_node = NULL;

    // מעבר על השרשרת וחיפוש המפתח
    while (current_offset != 0) {

        // בדיקה שה-Node נמצא במלואו בתוך הזיכרון
        if (current_offset > shm_size ||
            sizeof(kv_node) > shm_size - current_offset) {

            errno = EINVAL;
            return -1;
        }

        // שחזור Pointer מתוך ה-Offset
        kv_node *current_node = shm_offset_to_ptr(
            base,
            shm_size,
            current_offset
        );

        if (current_node == NULL) {
            errno = EINVAL;
            return -1;
        }

        // בדיקת תקינות אורכי השדות
        if (current_node->key_len > KVD_MAX_KEY_SIZE ||
            current_node->value_len > KVD_MAX_VALUE_SIZE) {

            errno = EINVAL;
            return -1;
        }

        // בדיקה האם מצאנו את המפתח
        if (current_node->key_len == key_len &&
            memcmp(current_node->key, key, key_len) == 0) {

            // בדיקת תקינות המונה לפני שינוי השרשרת
            if (table->entry_count == 0) {
                errno = EINVAL;
                return -1;
            }

            // שמירת ה-Offset של ה-Node הבא
            uint64_t next_offset = current_node->next_offset;

            // אם זה ה-Node הראשון בשרשרת
            if (previous_node == NULL) {

                // מעדכנים את ה-Bucket שיצביע ל-Node הבא
                table->buckets[bucket_index] = next_offset;
            }
            else {

                // אחרת מחברים את ה-Node הקודם
                // ישירות ל-Node הבא
                previous_node->next_offset = next_offset;
            }

            // עדכון מספר הרשומות בטבלה
            table->entry_count--;

            // המפתח נותק מהטבלה
            return 1;
        }

        // שמירת ה-Node הנוכחי כקודם
        previous_node = current_node;

        // מעבר ל-Node הבא
        current_offset = current_node->next_offset;
    }

    // המפתח לא נמצא בטבלה
    return 0;
}
/* עוטפת מחיקה מהטבלה בנעילת המיוטקס המשותף. */
int kv_delete(
    void *base,
    size_t shm_size,
    kv_hash_table *table,
    const char *key,
    uint32_t key_len
)
{
    // בדיקת תקינות הפרמטרים
    if (base == NULL || base == MAP_FAILED ||
        table == NULL || key == NULL ||
        key_len == 0 ||
        key_len > KVD_MAX_KEY_SIZE ||
        table->bucket_count != KVD_HASH_BUCKETS) {

        errno = EINVAL;
        return -1;
    }
    shared_memory_header* header = (shared_memory_header*)base;
    
    int ret = lock_shared_memory(header);

    if (ret == EOWNERDEAD) {
        errno = EOWNERDEAD;
        return -1;
    }
    if (ret == ENOTRECOVERABLE) {
        errno = ENOTRECOVERABLE;
        return -1;
    }
    if (ret == -1) {
        return -1;
    }
    int res_del = kv_delete_unlocked(
        base,
        shm_size,
        table,
        key,
        key_len
    );
    ret = pthread_mutex_unlock(&header->shm_mutex);
    if(ret != 0){
        errno = ret;
        return -1;
    }
    return res_del;
}
