#define _GNU_SOURCE

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <sys/mman.h>

#include "shared_memory.h"

#define TEST_SHM_SIZE 4096

typedef struct {
    void *base;
    shared_memory_header *header;
} test_arena;

static int failures;

#define CHECK(condition, message) do { \
    if (!(condition)) { \
        fprintf(stderr, "FAIL: %s (line %d)\n", message, __LINE__); \
        failures++; \
        return; \
    } \
} while (0)

static uint64_t aligned_header_end(void)
{
    size_t alignment = _Alignof(max_align_t);
    size_t offset = sizeof(shared_memory_header);
    size_t remainder = offset % alignment;

    if (remainder != 0) {
        offset += alignment - remainder;
    }

    return (uint64_t)offset;
}

static int arena_init(test_arena *arena)
{
    arena->base = mmap(NULL, TEST_SHM_SIZE, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (arena->base == MAP_FAILED) {
        perror("mmap");
        return -1;
    }

    arena->header = arena->base;
    arena->header->total_size = TEST_SHM_SIZE;
    arena->header->next_alloc_offset = aligned_header_end();
    return 0;
}

static void arena_destroy(test_arena *arena)
{
    if (arena->base != MAP_FAILED) {
        (void)munmap(arena->base, TEST_SHM_SIZE);
    }
}

static int begin_test(test_arena *arena)
{
    if (arena_init(arena) == -1) {
        failures++;
        return -1;
    }
    return 0;
}

static void test_successful_allocation(void)
{
    test_arena arena = { .base = MAP_FAILED, .header = NULL };
    if (begin_test(&arena) == -1) return;

    uint64_t original_offset = arena.header->next_alloc_offset;
    void *allocation = shm_alloc(arena.base, TEST_SHM_SIZE, 32);

    CHECK(allocation == (char *)arena.base + original_offset,
          "successful allocation returns the cursor address");
    CHECK(arena.header->next_alloc_offset == original_offset + 32,
          "successful allocation advances the cursor by its size");

    arena_destroy(&arena);
    puts("PASS: successful allocation");
}

static void test_correct_alignment(void)
{
    test_arena arena = { .base = MAP_FAILED, .header = NULL };
    if (begin_test(&arena) == -1) return;

    size_t alignment = _Alignof(max_align_t);
    arena.header->next_alloc_offset = aligned_header_end() + 1;
    void *allocation = shm_alloc(arena.base, TEST_SHM_SIZE, 3);

    CHECK(allocation != NULL, "aligned allocation succeeds");
    CHECK((uintptr_t)allocation % alignment == 0,
          "returned address satisfies max_align_t alignment");
    CHECK(arena.header->next_alloc_offset ==
              (uint64_t)((char *)allocation - (char *)arena.base) + 3,
          "aligned allocation advances cursor from its aligned start");

    arena_destroy(&arena);
    puts("PASS: correct memory alignment");
}

static void test_allocation_exceeds_available_memory(void)
{
    test_arena arena = { .base = MAP_FAILED, .header = NULL };
    if (begin_test(&arena) == -1) return;

    arena.header->next_alloc_offset = TEST_SHM_SIZE;
    uint64_t original_offset = arena.header->next_alloc_offset;
    errno = 0;
    void *allocation = shm_alloc(arena.base, TEST_SHM_SIZE, 1);

    CHECK(allocation == NULL, "allocation without remaining capacity fails");
    CHECK(errno == ENOMEM, "insufficient capacity reports ENOMEM");
    CHECK(arena.header->next_alloc_offset == original_offset,
          "capacity failure leaves the cursor unchanged");

    arena_destroy(&arena);
    puts("PASS: allocation exceeding available shared memory");
}

static void test_cursor_too_small(void)
{
    test_arena arena = { .base = MAP_FAILED, .header = NULL };
    if (begin_test(&arena) == -1) return;

    arena.header->next_alloc_offset = aligned_header_end() - 1;
    uint64_t original_offset = arena.header->next_alloc_offset;
    errno = 0;
    void *allocation = shm_alloc(arena.base, TEST_SHM_SIZE, 1);

    CHECK(allocation == NULL, "cursor inside the header is rejected");
    CHECK(errno == EINVAL, "too-small cursor reports EINVAL");
    CHECK(arena.header->next_alloc_offset == original_offset,
          "too-small cursor failure leaves the cursor unchanged");

    arena_destroy(&arena);
    puts("PASS: invalid cursor below minimum");
}

static void test_cursor_too_large(void)
{
    test_arena arena = { .base = MAP_FAILED, .header = NULL };
    if (begin_test(&arena) == -1) return;

    arena.header->next_alloc_offset = TEST_SHM_SIZE + 1;
    uint64_t original_offset = arena.header->next_alloc_offset;
    errno = 0;
    void *allocation = shm_alloc(arena.base, TEST_SHM_SIZE, 1);

    CHECK(allocation == NULL, "cursor beyond the region is rejected");
    CHECK(errno == EINVAL, "too-large cursor reports EINVAL");
    CHECK(arena.header->next_alloc_offset == original_offset,
          "too-large cursor failure leaves the cursor unchanged");

    arena_destroy(&arena);
    puts("PASS: invalid cursor above maximum");
}

static void test_zero_size(void)
{
    test_arena arena = { .base = MAP_FAILED, .header = NULL };
    if (begin_test(&arena) == -1) return;

    uint64_t original_offset = arena.header->next_alloc_offset;
    errno = 0;
    void *allocation = shm_alloc(arena.base, TEST_SHM_SIZE, 0);

    CHECK(allocation == NULL, "zero-size allocation is rejected");
    CHECK(errno == EINVAL, "zero-size allocation reports EINVAL");
    CHECK(arena.header->next_alloc_offset == original_offset,
          "zero-size failure leaves the cursor unchanged");

    arena_destroy(&arena);
    puts("PASS: zero-size allocation");
}

int main(void)
{
    test_successful_allocation();
    test_correct_alignment();
    test_allocation_exceeds_available_memory();
    test_cursor_too_small();
    test_cursor_too_large();
    test_zero_size();

    if (failures != 0) {
        fprintf(stderr, "%d test(s) failed\n", failures);
        return 1;
    }

    puts("All shm_alloc tests passed.");
    return 0;
}
