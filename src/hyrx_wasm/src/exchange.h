/// Hyrx WASM — Exchange: message router with binding matching.
///
/// Mirrors src/hyrx/core/exchange.mojo.
/// Supports direct, fanout, topic (*, #), and headers exchange types.

#ifndef HYRX_EXCHANGE_H
#define HYRX_EXCHANGE_H

#include "freestanding.h"

#define HYRX_EXCHANGE_MAX_BINDINGS 1024
#define HYRX_EXCHANGE_MAX_NAME 128
#define HYRX_EXCHANGE_MAX_RESULTS 64

typedef enum {
    HYRX_EXCHANGE_DIRECT = 0,
    HYRX_EXCHANGE_FANOUT = 1,
    HYRX_EXCHANGE_TOPIC  = 2,
    HYRX_EXCHANGE_HEADERS = 3,
} hyrx_exchange_type_t;

typedef struct {
    char queue_name[128];
    char routing_key[128];
} hyrx_binding_t;

typedef struct {
    char name[HYRX_EXCHANGE_MAX_NAME];
    hyrx_exchange_type_t type;
    hyrx_binding_t bindings[HYRX_EXCHANGE_MAX_BINDINGS];
    uint32_t binding_count;
} hyrx_exchange_t;

/// Create an exchange.
static inline hyrx_exchange_t *hyrx_exchange_create(const char *name, hyrx_exchange_type_t type) {
    if (!name || strlen(name) >= HYRX_EXCHANGE_MAX_NAME) return NULL;
    hyrx_exchange_t *ex = (hyrx_exchange_t *)calloc(1, sizeof(hyrx_exchange_t));
    if (!ex) return NULL;
    strncpy(ex->name, name, HYRX_EXCHANGE_MAX_NAME - 1);
    ex->type = type;
    return ex;
}

/// Destroy an exchange.
static inline void hyrx_exchange_destroy(hyrx_exchange_t *ex) {
    free(ex);
}

/// Add a binding. Returns 1 if added, 0 if duplicate.
static inline int hyrx_exchange_add_binding(hyrx_exchange_t *ex, const char *queue_name, const char *routing_key) {
    if (!ex || !queue_name || !routing_key ||
        strlen(queue_name) >= sizeof(ex->bindings[0].queue_name) ||
        strlen(routing_key) >= sizeof(ex->bindings[0].routing_key) ||
        ex->binding_count >= HYRX_EXCHANGE_MAX_BINDINGS) return 0;
    // Check for duplicate.
    for (uint32_t i = 0; i < ex->binding_count; i++) {
        if (strcmp(ex->bindings[i].queue_name, queue_name) == 0 &&
            strcmp(ex->bindings[i].routing_key, routing_key) == 0) {
            return 0;
        }
    }
    hyrx_binding_t *b = &ex->bindings[ex->binding_count++];
    strncpy(b->queue_name, queue_name, sizeof(b->queue_name) - 1);
    strncpy(b->routing_key, routing_key, sizeof(b->routing_key) - 1);
    return 1;
}

/// Remove a binding. Returns 1 if found and removed.
static inline int hyrx_exchange_remove_binding(hyrx_exchange_t *ex, const char *queue_name, const char *routing_key) {
    if (!ex) return 0;
    for (uint32_t i = 0; i < ex->binding_count; i++) {
        if (strcmp(ex->bindings[i].queue_name, queue_name) == 0 &&
            strcmp(ex->bindings[i].routing_key, routing_key) == 0) {
            for (uint32_t j = i; j < ex->binding_count - 1; j++) {
                ex->bindings[j] = ex->bindings[j + 1];
            }
            ex->binding_count--;
            return 1;
        }
    }
    return 0;
}

/// Check if a name is already in the result set.
static inline int hyrx_already_present(char results[][128], uint32_t count, const char *name) {
    for (uint32_t i = 0; i < count; i++) {
        if (strcmp(results[i], name) == 0) return 1;
    }
    return 0;
}

/// Split a dotted routing key into non-empty words. Empty segments are
/// collapsed, matching the legacy tokenizer's behaviour. Returns max+1 on overflow.
#define HYRX_TOPIC_MAX_WORDS 128
static inline uint32_t hyrx_topic_split(char *buffer, const char *parts[], uint32_t max_parts) {
    uint32_t count = 0;
    char *cursor = buffer;
    while (*cursor) {
        while (*cursor == '.') cursor++;
        if (!*cursor) break;
        if (count >= max_parts) return max_parts + 1u;
        parts[count++] = cursor;
        while (*cursor && *cursor != '.') cursor++;
        if (*cursor == '.') *cursor++ = 0;
    }
    return count;
}

/// Bounded O(key_words × pattern_words) AMQP topic matching.
/// Dynamic programming avoids the exponential backtracking of repeated '#'
/// wildcards and bounds both stack use and runtime by the protocol field size.
static inline int hyrx_topic_match(const char *routing_key, const char *pattern) {
    if (!routing_key || !pattern) return 0;
    if (strlen(routing_key) >= 256u || strlen(pattern) >= 128u) return 0;

    char key_buf[256];
    char pattern_buf[128];
    strncpy(key_buf, routing_key, sizeof(key_buf) - 1u);
    key_buf[sizeof(key_buf) - 1u] = 0;
    strncpy(pattern_buf, pattern, sizeof(pattern_buf) - 1u);
    pattern_buf[sizeof(pattern_buf) - 1u] = 0;

    const char *key_parts[HYRX_TOPIC_MAX_WORDS];
    const char *pattern_parts[HYRX_TOPIC_MAX_WORDS];
    uint32_t key_len = hyrx_topic_split(key_buf, key_parts, HYRX_TOPIC_MAX_WORDS);
    uint32_t pattern_len = hyrx_topic_split(pattern_buf, pattern_parts, HYRX_TOPIC_MAX_WORDS);
    if (key_len > HYRX_TOPIC_MAX_WORDS || pattern_len > HYRX_TOPIC_MAX_WORDS) return 0;

    uint8_t dp[HYRX_TOPIC_MAX_WORDS + 1u][HYRX_TOPIC_MAX_WORDS + 1u];
    memset(dp, 0, sizeof(dp));
    dp[0][0] = 1;

    for (uint32_t pi = 0; pi < pattern_len; pi++) {
        const char *word = pattern_parts[pi];
        for (uint32_t ki = 0; ki <= key_len; ki++) {
            if (!dp[pi][ki]) continue;
            if (strcmp(word, "#") == 0) {
                dp[pi + 1u][ki] = 1;             // '#' consumes zero words
                if (ki < key_len) dp[pi][ki + 1u] = 1; // or one more word
            } else if (ki < key_len &&
                       (strcmp(word, "*") == 0 || strcmp(word, key_parts[ki]) == 0)) {
                dp[pi + 1u][ki + 1u] = 1;
            }
        }
    }
    return dp[pattern_len][key_len] != 0;
}

static inline int hyrx_exchange_add_result(
    char results[][128], uint32_t *count, uint32_t max_results, const char *queue_name
) {
    if (hyrx_already_present(results, *count, queue_name)) return 1;
    if (*count >= max_results) return 0;
    strncpy(results[*count], queue_name, 127);
    results[*count][127] = 0;
    (*count)++;
    return 1;
}

/// Match routing key to bound queues. Returns count of matched queues.
/// results[] receives pointers into exchange's binding names (valid until exchange modified).
static inline uint32_t hyrx_exchange_match(
    const hyrx_exchange_t *ex,
    const char *routing_key,
    char results[][128],
    uint32_t max_results
) {
    if (!ex || !routing_key || !results || max_results == 0) return 0;

    uint32_t count = 0;
    for (uint32_t i = 0; i < ex->binding_count; i++) {
        int matched = 0;
        switch (ex->type) {
            case HYRX_EXCHANGE_DIRECT:
                matched = strcmp(ex->bindings[i].routing_key, routing_key) == 0;
                break;
            case HYRX_EXCHANGE_FANOUT:
                matched = 1;
                break;
            case HYRX_EXCHANGE_TOPIC:
                matched = hyrx_topic_match(routing_key, ex->bindings[i].routing_key);
                break;
            case HYRX_EXCHANGE_HEADERS:
                // Header-argument bindings are not represented by this ABI.
                matched = 0;
                break;
            default:
                return 0;
        }
        if (matched && !hyrx_exchange_add_result(
            results, &count, max_results, ex->bindings[i].queue_name
        )) {
            // Explicit overflow sentinel. Callers must fail the publish
            // rather than silently route to only the first max_results queues.
            return 0xffffffffu;
        }
    }
    return count;
}

#endif // HYRX_EXCHANGE_H
