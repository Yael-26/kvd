/* טיפוסים וממשק לניהול טבלת מפתח-ערך בזיכרון משותף בין תהליכים. */
#ifndef SHARED_MEMORY_H
#define SHARED_MEMORY_H
#include <stdint.h>
#include <stddef.h>
#include <pthread.h>
#include "shared_memory.h"

#define KVD_SHM_SIZE (10 * 1024 * 1024)
#define KVD_MAGIC 0x4B564431
#define KVD_HASH_BUCKETS 256
#define KVD_MAX_KEY_SIZE 128
#define KVD_MAX_VALUE_SIZE 1024

typedef struct shared_memory_header{
    uint32_t magic;
    uint32_t version;
    size_t total_size;
    uint64_t next_alloc_offset;
    uint64_t hash_table_offset;
    pthread_mutex_t shm_mutex;
    uint32_t initialized;
} shared_memory_header;

typedef struct {
    uint64_t next_offset;
    uint32_t key_len;
    uint32_t value_len;
    char key[KVD_MAX_KEY_SIZE];
    char value[KVD_MAX_VALUE_SIZE];
} kv_node;

typedef struct {
    uint64_t buckets[KVD_HASH_BUCKETS];
    uint32_t bucket_count;
    uint32_t entry_count;
} kv_hash_table;



/* יצירת המאגר, אתחולו, המרת מצביעים ל-Offsets וגישה לטבלת הנתונים. */
int create_shared_memory(void);
void *map_shared_memory(int fd);
int initialize_shared_memory(void *ptr);
void *shm_offset_to_ptr(void *base, size_t shm_size, uint64_t offset);
int shm_ptr_to_offset(void *base, size_t shm_size, const void *ptr, uint64_t *offset);
void *shm_alloc(void *base, size_t shm_size, size_t size);
kv_hash_table *create_hash_table(void *base, size_t shm_size, uint64_t *table_offset);
uint32_t hash_key(const char *key, uint32_t key_len);
int kv_set_unlocked(void *base, size_t shm_size, kv_hash_table *table, const char *key, uint32_t key_len, const char *value, uint32_t value_len);
int kv_get_unlocked( void *base,size_t shm_size, kv_hash_table *table, const char *key, uint32_t key_len, char *value_out, uint32_t value_capacity, uint32_t *value_len_out);
int kv_delete_unlocked( void *base, size_t shm_size, kv_hash_table *table, const char *key, uint32_t key_len);
int kv_set(void *base, size_t shm_size, kv_hash_table *table, const char *key, uint32_t key_len, const char *value, uint32_t value_len);
int kv_get( void *base,size_t shm_size, kv_hash_table *table, const char *key, uint32_t key_len, char *value_out, uint32_t value_capacity, uint32_t *value_len_out);
int kv_delete( void *base, size_t shm_size, kv_hash_table *table, const char *key, uint32_t key_len);
int lock_shared_memory(shared_memory_header *header);

#endif