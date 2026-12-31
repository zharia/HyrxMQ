/// Hyrx WASM — runtime support.
///
/// Native builds use the host C runtime. WASM builds use a bounded-by-linear-
/// memory allocator with free-list reuse and WebAssembly memory growth. The
/// allocator is single-threaded, matching the current WASM engine contract.

#ifndef HYRX_RUNTIME_H
#define HYRX_RUNTIME_H

#ifdef __wasm__

typedef unsigned long size_t;
typedef unsigned char uint8_t;
typedef unsigned short uint16_t;
typedef unsigned int uint32_t;
typedef unsigned long long uint64_t;
typedef unsigned int uintptr_t;
typedef signed char int8_t;
typedef short int16_t;
typedef int int32_t;
typedef long long int64_t;
#define NULL ((void*)0)

extern uint8_t __heap_base;

#define HYRX_WASM_PAGE_BYTES 65536u
#define HYRX_WASM_ALIGN 8u
#define HYRX_WASM_ALLOC_MAGIC 0x48595258u
#define HYRX_WASM_FREE_MAGIC  0x46524545u

typedef struct hyrx_wasm_block {
    size_t size;
    struct hyrx_wasm_block *next;
    uint32_t magic;
} hyrx_wasm_block_t;

#define HYRX_WASM_BLOCK_BYTES ((sizeof(hyrx_wasm_block_t) + (HYRX_WASM_ALIGN - 1u)) & ~(HYRX_WASM_ALIGN - 1u))

static uint8_t *_hyrx_heap_end = &__heap_base;
static hyrx_wasm_block_t *_hyrx_free_list = NULL;

static inline size_t hyrx_align_size(size_t size) {
    return (size + (HYRX_WASM_ALIGN - 1u)) & ~(HYRX_WASM_ALIGN - 1u);
}

static inline int hyrx_wasm_ensure_memory(size_t bytes) {
    // Perform page arithmetic in 64 bits: wasm32 size_t multiplication can
    // otherwise wrap when memory approaches the 4 GiB address-space ceiling.
    uint64_t heap_address = (uint64_t)(uintptr_t)_hyrx_heap_end;
    uint64_t memory_pages = (uint64_t)__builtin_wasm_memory_size(0);
    uint64_t memory_bytes = memory_pages * (uint64_t)HYRX_WASM_PAGE_BYTES;
    uint64_t required_end = heap_address + (uint64_t)bytes;
    uint64_t address_limit = (uint64_t)(uintptr_t)~(uintptr_t)0;
    if (required_end < heap_address || required_end > address_limit) return 0;
    if (required_end <= memory_bytes) return 1;

    uint64_t missing = required_end - memory_bytes;
    uint64_t pages = missing / HYRX_WASM_PAGE_BYTES;
    if ((missing % HYRX_WASM_PAGE_BYTES) != 0) pages++;
    if (pages == 0 || pages > 0xffffffffu) return 0;
    return __builtin_wasm_memory_grow(0, (uint32_t)pages) != (uint32_t)-1;
}

static inline void *malloc(size_t requested) {
    size_t size = requested ? requested : 1u;
    if (size > (size_t)-1 - (HYRX_WASM_ALIGN - 1u)) return NULL;
    size = hyrx_align_size(size);

    hyrx_wasm_block_t *previous = NULL;
    hyrx_wasm_block_t *block = _hyrx_free_list;
    while (block) {
        if (block->magic == HYRX_WASM_FREE_MAGIC && block->size >= size) {
            size_t remainder = block->size - size;
            if (remainder >= HYRX_WASM_BLOCK_BYTES + HYRX_WASM_ALIGN) {
                hyrx_wasm_block_t *split = (hyrx_wasm_block_t *)(
                    (uint8_t *)block + HYRX_WASM_BLOCK_BYTES + size
                );
                split->size = remainder - HYRX_WASM_BLOCK_BYTES;
                split->next = block->next;
                split->magic = HYRX_WASM_FREE_MAGIC;
                if (previous) previous->next = split;
                else _hyrx_free_list = split;
                block->size = size;
            } else {
                if (previous) previous->next = block->next;
                else _hyrx_free_list = block->next;
            }
            block->next = NULL;
            block->magic = HYRX_WASM_ALLOC_MAGIC;
            return (uint8_t *)block + HYRX_WASM_BLOCK_BYTES;
        }
        previous = block;
        block = block->next;
    }

    uint64_t raw_end = (uint64_t)(uintptr_t)_hyrx_heap_end;
    uint64_t aligned_end64 = (raw_end + HYRX_WASM_ALIGN - 1u)
        & ~((uint64_t)HYRX_WASM_ALIGN - 1u);
    uint64_t address_limit = (uint64_t)(uintptr_t)~(uintptr_t)0;
    if (aligned_end64 > address_limit) return NULL;
    if (size > (size_t)-1 - HYRX_WASM_BLOCK_BYTES) return NULL;
    size_t total = HYRX_WASM_BLOCK_BYTES + size;
    if (aligned_end64 + (uint64_t)total > address_limit) return NULL;

    uintptr_t aligned_end = (uintptr_t)aligned_end64;
    _hyrx_heap_end = (uint8_t *)aligned_end;
    if (!hyrx_wasm_ensure_memory(total)) return NULL;

    block = (hyrx_wasm_block_t *)_hyrx_heap_end;
    block->size = size;
    block->next = NULL;
    block->magic = HYRX_WASM_ALLOC_MAGIC;
    _hyrx_heap_end = (uint8_t *)(aligned_end + total);
    return (uint8_t *)block + HYRX_WASM_BLOCK_BYTES;
}

static inline void free(void *ptr) {
    if (!ptr) return;

    // Validate the pointer range and alignment before subtracting the header
    // or dereferencing memory. Invalid host pointers and double frees fail closed.
    uint64_t user_address = (uint64_t)(uintptr_t)ptr;
    uint64_t heap_base = (uint64_t)(uintptr_t)&__heap_base;
    uint64_t heap_end = (uint64_t)(uintptr_t)_hyrx_heap_end;
    if (heap_end < heap_base + HYRX_WASM_BLOCK_BYTES ||
        user_address < heap_base + HYRX_WASM_BLOCK_BYTES ||
        user_address >= heap_end) return;

    uint64_t block_address64 = user_address - HYRX_WASM_BLOCK_BYTES;
    if ((block_address64 & (HYRX_WASM_ALIGN - 1u)) != 0 ||
        block_address64 < heap_base ||
        block_address64 + HYRX_WASM_BLOCK_BYTES > heap_end) return;

    hyrx_wasm_block_t *block = (hyrx_wasm_block_t *)(uintptr_t)block_address64;
    if (block->magic != HYRX_WASM_ALLOC_MAGIC) return;
    uint64_t block_end = block_address64 + HYRX_WASM_BLOCK_BYTES + (uint64_t)block->size;
    if (block_end < block_address64 || block_end > heap_end) return;

    block->magic = HYRX_WASM_FREE_MAGIC;
    hyrx_wasm_block_t *previous = NULL;
    hyrx_wasm_block_t *next = _hyrx_free_list;
    uintptr_t address = (uintptr_t)block;
    while (next && (uintptr_t)next < address) {
        previous = next;
        next = next->next;
    }
    block->next = next;
    if (previous) previous->next = block;
    else _hyrx_free_list = block;

    if (next && address + HYRX_WASM_BLOCK_BYTES + block->size == (uintptr_t)next) {
        block->size += HYRX_WASM_BLOCK_BYTES + next->size;
        block->next = next->next;
    }
    if (previous && (uintptr_t)previous + HYRX_WASM_BLOCK_BYTES + previous->size == address) {
        previous->size += HYRX_WASM_BLOCK_BYTES + block->size;
        previous->next = block->next;
    }
}

static inline void *calloc(size_t nmemb, size_t size) {
    if (size != 0 && nmemb > (size_t)-1 / size) return NULL;
    size_t total = nmemb * size;
    void *ptr = malloc(total);
    if (!ptr) return NULL;
    uint8_t *bytes = (uint8_t *)ptr;
    for (size_t i = 0; i < total; i++) bytes[i] = 0;
    return ptr;
}

static inline size_t strlen(const char *s) {
    size_t n = 0;
    while (*s++) n++;
    return n;
}

static inline int strcmp(const char *a, const char *b) {
    while (*a && *a == *b) { a++; b++; }
    return (unsigned char)*a - (unsigned char)*b;
}

static inline char *strncpy(char *dst, const char *src, size_t n) {
    size_t i;
    for (i = 0; i < n && src[i]; i++) dst[i] = src[i];
    for (; i < n; i++) dst[i] = 0;
    return dst;
}

static inline void *memcpy(void *dst, const void *src, size_t n) {
    uint8_t *d = (uint8_t *)dst;
    const uint8_t *s = (const uint8_t *)src;
    for (size_t i = 0; i < n; i++) d[i] = s[i];
    return dst;
}

static inline void *memset(void *s, int c, size_t n) {
    uint8_t *p = (uint8_t *)s;
    for (size_t i = 0; i < n; i++) p[i] = (uint8_t)c;
    return s;
}

static char *_strtok_last = NULL;
static inline char *strtok(char *str, const char *delim) {
    char *start = str ? str : _strtok_last;
    if (!start) return NULL;
    while (*start) {
        const char *d = delim;
        int is_delim = 0;
        while (*d) { if (*start == *d) { is_delim = 1; break; } d++; }
        if (!is_delim) break;
        start++;
    }
    if (!*start) { _strtok_last = NULL; return NULL; }
    char *token = start;
    while (*start) {
        const char *d = delim;
        while (*d) {
            if (*start == *d) {
                *start = 0;
                _strtok_last = start + 1;
                return token;
            }
            d++;
        }
        start++;
    }
    _strtok_last = NULL;
    return token;
}

#else
#include <stdlib.h>
#include <string.h>
#include <stdint.h>

#ifdef HYRX_TEST_ALLOCATOR
// Native-test-only deterministic allocation failure injection. Production
// native and WASM builds do not define this macro and retain libc allocation.
static long _hyrx_test_allocations_before_failure = -1;

static inline void hyrx_test_allocator_fail_after(long successful_allocations) {
    _hyrx_test_allocations_before_failure = successful_allocations;
}

static inline void hyrx_test_allocator_reset(void) {
    _hyrx_test_allocations_before_failure = -1;
}

static inline int hyrx_test_allocator_should_fail(void) {
    if (_hyrx_test_allocations_before_failure < 0) return 0;
    if (_hyrx_test_allocations_before_failure == 0) return 1;
    _hyrx_test_allocations_before_failure--;
    return 0;
}

static inline void *hyrx_test_malloc(size_t size) {
    if (hyrx_test_allocator_should_fail()) return NULL;
    return malloc(size);
}

static inline void *hyrx_test_calloc(size_t count, size_t size) {
    if (hyrx_test_allocator_should_fail()) return NULL;
    return calloc(count, size);
}

#define malloc(size) hyrx_test_malloc(size)
#define calloc(count, size) hyrx_test_calloc(count, size)
#endif
#endif

#endif // HYRX_RUNTIME_H
