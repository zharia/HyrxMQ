/// Hyrx WASM — Engine: top-level broker combining queues + exchanges + consumers.
///
/// Mirrors src/hyrx/embedded/api.mojo (HyrxEngine).

#ifndef HYRX_ENGINE_H
#define HYRX_ENGINE_H

#include "queue.h"
#include "exchange.h"
#include "pool.h"
#include "freestanding.h"

#define HYRX_ENGINE_MAX_QUEUES 256
#define HYRX_ENGINE_MAX_EXCHANGES 256
#define HYRX_ENGINE_MAX_CONSUMERS 1024
#define HYRX_ENGINE_MAX_NAME 128
#define HYRX_ENGINE_QUEUE_INDEX_CAPACITY 512
#define HYRX_ENGINE_EXCHANGE_INDEX_CAPACITY 512
#define HYRX_ENGINE_CONSUMER_INDEX_CAPACITY 2048
#define HYRX_ENGINE_INDEX_TOMBSTONE 0xffffffffu

typedef struct {
    const char *name; // points into the owned queue/exchange object
    uint32_t index_plus_one; // 0 = empty; 0xffffffffu = tombstone
} hyrx_engine_name_index_t;

typedef struct {
    uint64_t id;
    uint32_t index_plus_one; // 0 = empty; 0xffffffffu = tombstone
} hyrx_engine_id_index_t;

static inline uint32_t hyrx_engine_hash_name(const char *name) {
    uint32_t hash = 2166136261u;
    if (!name) return hash;
    for (const unsigned char *p = (const unsigned char *)name; *p; p++) {
        hash ^= *p;
        hash *= 16777619u;
    }
    return hash;
}

static inline uint32_t hyrx_engine_hash_id(uint64_t id) {
    id ^= id >> 30;
    id *= 0xbf58476d1ce4e5b9ULL;
    id ^= id >> 27;
    id *= 0x94d049bb133111ebULL;
    id ^= id >> 31;
    return (uint32_t)id;
}

static inline int hyrx_engine_name_index_find(
    const hyrx_engine_name_index_t *table, uint32_t capacity, const char *name
) {
    if (!table || !capacity || !name) return -1;
    uint32_t mask = capacity - 1;
    uint32_t slot = hyrx_engine_hash_name(name) & mask;
    for (uint32_t probe = 0; probe < capacity; probe++) {
        const hyrx_engine_name_index_t *entry = &table[slot];
        if (entry->index_plus_one == 0) return -1;
        if (entry->index_plus_one != HYRX_ENGINE_INDEX_TOMBSTONE &&
            strcmp(entry->name, name) == 0) return (int)(entry->index_plus_one - 1);
        slot = (slot + 1) & mask;
    }
    return -1;
}

static inline int hyrx_engine_name_index_insert(
    hyrx_engine_name_index_t *table, uint32_t capacity, const char *name, uint32_t index
) {
    if (!table || !capacity || !name || index >= HYRX_ENGINE_INDEX_TOMBSTONE - 1) return 0;
    uint32_t mask = capacity - 1;
    uint32_t slot = hyrx_engine_hash_name(name) & mask;
    uint32_t tombstone = 0xffffffffu;
    for (uint32_t probe = 0; probe < capacity; probe++) {
        hyrx_engine_name_index_t *entry = &table[slot];
        if (entry->index_plus_one == HYRX_ENGINE_INDEX_TOMBSTONE && tombstone == 0xffffffffu) tombstone = slot;
        if (entry->index_plus_one == 0) {
            if (tombstone != 0xffffffffu) entry = &table[tombstone];
            entry->name = name;
            entry->index_plus_one = index + 1;
            return 1;
        }
        if (entry->index_plus_one != HYRX_ENGINE_INDEX_TOMBSTONE && strcmp(entry->name, name) == 0) return 0;
        slot = (slot + 1) & mask;
    }
    if (tombstone != 0xffffffffu) {
        hyrx_engine_name_index_t *entry = &table[tombstone];
        entry->name = name;
        entry->index_plus_one = index + 1;
        return 1;
    }
    return 0;
}

static inline void hyrx_engine_name_index_remove(
    hyrx_engine_name_index_t *table, uint32_t capacity, const char *name
) {
    if (!table || !capacity || !name) return;
    uint32_t mask = capacity - 1;
    uint32_t slot = hyrx_engine_hash_name(name) & mask;
    for (uint32_t probe = 0; probe < capacity; probe++) {
        hyrx_engine_name_index_t *entry = &table[slot];
        if (entry->index_plus_one == 0) return;
        if (entry->index_plus_one != HYRX_ENGINE_INDEX_TOMBSTONE && strcmp(entry->name, name) == 0) {
            entry->index_plus_one = HYRX_ENGINE_INDEX_TOMBSTONE;
            return;
        }
        slot = (slot + 1) & mask;
    }
}

static inline void hyrx_engine_name_index_update(
    hyrx_engine_name_index_t *table, uint32_t capacity, const char *name, uint32_t index
) {
    if (!table || !capacity || !name) return;
    uint32_t mask = capacity - 1;
    uint32_t slot = hyrx_engine_hash_name(name) & mask;
    for (uint32_t probe = 0; probe < capacity; probe++) {
        hyrx_engine_name_index_t *entry = &table[slot];
        if (entry->index_plus_one == 0) return;
        if (entry->index_plus_one != HYRX_ENGINE_INDEX_TOMBSTONE && strcmp(entry->name, name) == 0) {
            entry->index_plus_one = index + 1;
            return;
        }
        slot = (slot + 1) & mask;
    }
}

static inline int hyrx_engine_id_index_find(
    const hyrx_engine_id_index_t *table, uint32_t capacity, uint64_t id
) {
    if (!table || !capacity || id == 0) return -1;
    uint32_t mask = capacity - 1;
    uint32_t slot = hyrx_engine_hash_id(id) & mask;
    for (uint32_t probe = 0; probe < capacity; probe++) {
        const hyrx_engine_id_index_t *entry = &table[slot];
        if (entry->index_plus_one == 0) return -1;
        if (entry->index_plus_one != HYRX_ENGINE_INDEX_TOMBSTONE && entry->id == id)
            return (int)(entry->index_plus_one - 1);
        slot = (slot + 1) & mask;
    }
    return -1;
}

static inline int hyrx_engine_id_index_insert(
    hyrx_engine_id_index_t *table, uint32_t capacity, uint64_t id, uint32_t index
) {
    if (!table || !capacity || id == 0 || index >= HYRX_ENGINE_INDEX_TOMBSTONE - 1) return 0;
    uint32_t mask = capacity - 1;
    uint32_t slot = hyrx_engine_hash_id(id) & mask;
    uint32_t tombstone = 0xffffffffu;
    for (uint32_t probe = 0; probe < capacity; probe++) {
        hyrx_engine_id_index_t *entry = &table[slot];
        if (entry->index_plus_one == HYRX_ENGINE_INDEX_TOMBSTONE && tombstone == 0xffffffffu) tombstone = slot;
        if (entry->index_plus_one == 0) {
            if (tombstone != 0xffffffffu) entry = &table[tombstone];
            entry->id = id;
            entry->index_plus_one = index + 1;
            return 1;
        }
        if (entry->index_plus_one != HYRX_ENGINE_INDEX_TOMBSTONE && entry->id == id) return 0;
        slot = (slot + 1) & mask;
    }
    if (tombstone != 0xffffffffu) {
        table[tombstone].id = id;
        table[tombstone].index_plus_one = index + 1;
        return 1;
    }
    return 0;
}

static inline void hyrx_engine_id_index_remove(
    hyrx_engine_id_index_t *table, uint32_t capacity, uint64_t id
) {
    if (!table || !capacity || id == 0) return;
    uint32_t mask = capacity - 1;
    uint32_t slot = hyrx_engine_hash_id(id) & mask;
    for (uint32_t probe = 0; probe < capacity; probe++) {
        hyrx_engine_id_index_t *entry = &table[slot];
        if (entry->index_plus_one == 0) return;
        if (entry->index_plus_one != HYRX_ENGINE_INDEX_TOMBSTONE && entry->id == id) {
            entry->index_plus_one = HYRX_ENGINE_INDEX_TOMBSTONE;
            return;
        }
        slot = (slot + 1) & mask;
    }
}

static inline void hyrx_engine_id_index_update(
    hyrx_engine_id_index_t *table, uint32_t capacity, uint64_t id, uint32_t index
) {
    if (!table || !capacity || id == 0) return;
    uint32_t mask = capacity - 1;
    uint32_t slot = hyrx_engine_hash_id(id) & mask;
    for (uint32_t probe = 0; probe < capacity; probe++) {
        hyrx_engine_id_index_t *entry = &table[slot];
        if (entry->index_plus_one == 0) return;
        if (entry->index_plus_one != HYRX_ENGINE_INDEX_TOMBSTONE && entry->id == id) {
            entry->index_plus_one = index + 1;
            return;
        }
        slot = (slot + 1) & mask;
    }
}

typedef struct {
    uint64_t id;
    char queue_name[128];
    uint32_t prefetch;
    uint32_t outstanding;
} hyrx_consumer_t;

typedef struct {
    uint64_t messages_published;
    uint64_t messages_delivered;
    uint64_t messages_acknowledged;
    uint64_t messages_rejected;
    uint32_t active_queues;
    uint32_t active_consumers;
} hyrx_engine_stats_t;

typedef struct {
    hyrx_queue_t *queues[HYRX_ENGINE_MAX_QUEUES];
    uint32_t queue_count;
    hyrx_engine_name_index_t queue_index[HYRX_ENGINE_QUEUE_INDEX_CAPACITY];

    hyrx_exchange_t *exchanges[HYRX_ENGINE_MAX_EXCHANGES];
    uint32_t exchange_count;
    hyrx_engine_name_index_t exchange_index[HYRX_ENGINE_EXCHANGE_INDEX_CAPACITY];

    hyrx_consumer_t consumers[HYRX_ENGINE_MAX_CONSUMERS];
    uint32_t consumer_count;
    hyrx_engine_id_index_t consumer_index[HYRX_ENGINE_CONSUMER_INDEX_CAPACITY];
    uint64_t next_consumer_id;

    hyrx_pool_t *pool;

    uint64_t messages_published;
    uint64_t messages_delivered;
    uint64_t messages_acknowledged;
    uint64_t messages_rejected;

    uint32_t default_queue_capacity;
} hyrx_engine_t;

static inline void hyrx_engine_destroy(hyrx_engine_t *e);

// ---- Lookup helpers (declared first, defined after struct) ----

static inline int hyrx_engine_find_exchange(const hyrx_engine_t *e, const char *name) {
    if (!e || !name) return -1;
    int index = hyrx_engine_name_index_find(e->exchange_index, HYRX_ENGINE_EXCHANGE_INDEX_CAPACITY, name);
    if (index < 0 || (uint32_t)index >= e->exchange_count) return -1;
    return strcmp(e->exchanges[index]->name, name) == 0 ? index : -1;
}

static inline int hyrx_engine_find_queue(const hyrx_engine_t *e, const char *name) {
    if (!e || !name) return -1;
    int index = hyrx_engine_name_index_find(e->queue_index, HYRX_ENGINE_QUEUE_INDEX_CAPACITY, name);
    if (index < 0 || (uint32_t)index >= e->queue_count) return -1;
    return strcmp(e->queues[index]->name, name) == 0 ? index : -1;
}

static inline int hyrx_engine_find_consumer(const hyrx_engine_t *e, uint64_t consumer_id) {
    if (!e || consumer_id == 0) return -1;
    int index = hyrx_engine_id_index_find(e->consumer_index, HYRX_ENGINE_CONSUMER_INDEX_CAPACITY, consumer_id);
    if (index < 0 || (uint32_t)index >= e->consumer_count) return -1;
    return e->consumers[index].id == consumer_id ? index : -1;
}

// ---- Topology ----

static inline int hyrx_engine_declare_exchange(hyrx_engine_t *e, const char *name, hyrx_exchange_type_t type) {
    if (!e || !name || e->exchange_count >= HYRX_ENGINE_MAX_EXCHANGES) return 0;
    if (type < HYRX_EXCHANGE_DIRECT || type > HYRX_EXCHANGE_TOPIC) return 0;
    if (hyrx_engine_find_exchange(e, name) >= 0) return 0;
    hyrx_exchange_t *exchange = hyrx_exchange_create(name, type);
    if (!exchange) return 0;
    uint32_t index = e->exchange_count;
    if (!hyrx_engine_name_index_insert(e->exchange_index, HYRX_ENGINE_EXCHANGE_INDEX_CAPACITY, exchange->name, index)) {
        hyrx_exchange_destroy(exchange);
        return 0;
    }
    e->exchanges[e->exchange_count++] = exchange;
    return 1;
}

static inline int hyrx_engine_declare_queue(hyrx_engine_t *e, const char *name) {
    if (!e || !name || e->queue_count >= HYRX_ENGINE_MAX_QUEUES) return 0;
    if (hyrx_engine_find_queue(e, name) >= 0) return 0;
    hyrx_queue_t *queue = hyrx_queue_create(name, e->default_queue_capacity);
    if (!queue) return 0;
    uint32_t index = e->queue_count;
    if (!hyrx_engine_name_index_insert(e->queue_index, HYRX_ENGINE_QUEUE_INDEX_CAPACITY, queue->name, index)) {
        hyrx_queue_destroy(queue);
        return 0;
    }
    e->queues[e->queue_count++] = queue;
    return 1;
}

static inline int hyrx_engine_bind_queue(hyrx_engine_t *e, const char *queue_name, const char *exchange_name, const char *routing_key) {
    if (!e || !queue_name || !exchange_name || !routing_key) return 0;
    int ex_idx = hyrx_engine_find_exchange(e, exchange_name);
    if (ex_idx < 0 || hyrx_engine_find_queue(e, queue_name) < 0) return 0;
    return hyrx_exchange_add_binding(e->exchanges[ex_idx], queue_name, routing_key);
}

static inline int hyrx_engine_unbind_queue(hyrx_engine_t *e, const char *queue_name, const char *exchange_name, const char *routing_key) {
    if (!e || !queue_name || !exchange_name || !routing_key) return 0;
    int ex_idx = hyrx_engine_find_exchange(e, exchange_name);
    if (ex_idx < 0) return 0;
    return hyrx_exchange_remove_binding(e->exchanges[ex_idx], queue_name, routing_key);
}

/// Purge ready messages from a queue; unacknowledged deliveries remain in flight.
static inline uint32_t hyrx_engine_purge_queue(hyrx_engine_t *e, const char *name) {
    if (!e || !name) return 0xffffffffu;
    int index = hyrx_engine_find_queue(e, name);
    if (index < 0) return 0xffffffffu;
    return hyrx_queue_purge(e->queues[index]);
}

static inline int hyrx_engine_delete_queue(hyrx_engine_t *e, const char *name) {
    if (!e || !name) return -1;
    int idx = hyrx_engine_find_queue(e, name);
    if (idx < 0) return -1;
    uint32_t total = hyrx_queue_total(e->queues[idx]);

    // Remove every binding to the deleted queue.
    for (uint32_t ex = 0; ex < e->exchange_count; ex++) {
        hyrx_exchange_t *exchange = e->exchanges[ex];
        uint32_t binding = 0;
        while (binding < exchange->binding_count) {
            if (strcmp(exchange->bindings[binding].queue_name, name) == 0) {
                char routing_key[128];
                strncpy(routing_key, exchange->bindings[binding].routing_key, sizeof(routing_key) - 1);
                routing_key[sizeof(routing_key) - 1] = 0;
                hyrx_exchange_remove_binding(exchange, name, routing_key);
            } else {
                binding++;
            }
        }
    }

    // Consumers attached to a deleted queue cease to exist with it.
    uint32_t consumer = 0;
    while (consumer < e->consumer_count) {
        if (strcmp(e->consumers[consumer].queue_name, name) == 0) {
            uint64_t removed_id = e->consumers[consumer].id;
            hyrx_engine_id_index_remove(e->consumer_index, HYRX_ENGINE_CONSUMER_INDEX_CAPACITY, removed_id);
            for (uint32_t j = consumer; j < e->consumer_count - 1; j++) {
                e->consumers[j] = e->consumers[j + 1];
                hyrx_engine_id_index_update(e->consumer_index, HYRX_ENGINE_CONSUMER_INDEX_CAPACITY,
                    e->consumers[j].id, j);
            }
            e->consumer_count--;
            e->consumers[e->consumer_count] = (hyrx_consumer_t){0};
        } else {
            consumer++;
        }
    }

    hyrx_engine_name_index_remove(e->queue_index, HYRX_ENGINE_QUEUE_INDEX_CAPACITY, name);
    hyrx_queue_destroy(e->queues[idx]);
    for (uint32_t i = (uint32_t)idx; i < e->queue_count - 1; i++) {
        e->queues[i] = e->queues[i + 1];
        hyrx_engine_name_index_update(e->queue_index, HYRX_ENGINE_QUEUE_INDEX_CAPACITY, e->queues[i]->name, i);
    }
    e->queue_count--;
    e->queues[e->queue_count] = NULL;
    return (int)total;
}

static inline int hyrx_engine_delete_exchange(hyrx_engine_t *e, const char *name) {
    if (!e || !name) return -1;
    int idx = hyrx_engine_find_exchange(e, name);
    if (idx < 0) return -1;
    hyrx_engine_name_index_remove(e->exchange_index, HYRX_ENGINE_EXCHANGE_INDEX_CAPACITY, name);
    hyrx_exchange_destroy(e->exchanges[idx]);
    for (uint32_t i = (uint32_t)idx; i < e->exchange_count - 1; i++) {
        e->exchanges[i] = e->exchanges[i + 1];
        hyrx_engine_name_index_update(e->exchange_index, HYRX_ENGINE_EXCHANGE_INDEX_CAPACITY, e->exchanges[i]->name, i);
    }
    e->exchange_count--;
    e->exchanges[e->exchange_count] = NULL;
    return 0;
}

static inline int hyrx_engine_has_queue(const hyrx_engine_t *e, const char *name) {
    return hyrx_engine_find_queue(e, name) >= 0;
}

static inline int hyrx_engine_has_exchange(const hyrx_engine_t *e, const char *name) {
    return hyrx_engine_find_exchange(e, name) >= 0;
}

// ---- Lifecycle ----

static inline hyrx_engine_t *hyrx_engine_create_with_capacity(uint32_t queue_capacity) {
    if (queue_capacity > HYRX_QUEUE_MAX_MESSAGES) return NULL;
    hyrx_engine_t *e = (hyrx_engine_t *)calloc(1, sizeof(hyrx_engine_t));
    if (!e) return NULL;
    e->default_queue_capacity = queue_capacity > 0 ? queue_capacity : 1024;
    e->next_consumer_id = 1;
    e->pool = hyrx_pool_create(4096, 64);
    if (!e->pool ||
        !hyrx_engine_declare_exchange(e, "", HYRX_EXCHANGE_DIRECT) ||
        !hyrx_engine_declare_exchange(e, "amq.direct", HYRX_EXCHANGE_DIRECT) ||
        !hyrx_engine_declare_exchange(e, "amq.fanout", HYRX_EXCHANGE_FANOUT) ||
        !hyrx_engine_declare_exchange(e, "amq.topic", HYRX_EXCHANGE_TOPIC)) {
        hyrx_engine_destroy(e);
        return NULL;
    }
    return e;
}

static inline hyrx_engine_t *hyrx_engine_create(void) {
    return hyrx_engine_create_with_capacity(1024);
}

static inline void hyrx_engine_destroy(hyrx_engine_t *e) {
    if (!e) return;
    for (uint32_t i = 0; i < e->queue_count; i++) hyrx_queue_destroy(e->queues[i]);
    for (uint32_t i = 0; i < e->exchange_count; i++) hyrx_exchange_destroy(e->exchanges[i]);
    if (e->pool) hyrx_pool_destroy(e->pool);
    free(e);
}

// ---- Messaging ----

static inline uint32_t hyrx_engine_publish(hyrx_engine_t *e, const hyrx_message_t *msg, const char *exchange_name) {
    if (!e || !msg || !exchange_name) return 0;
    int ex_idx = hyrx_engine_find_exchange(e, exchange_name);
    if (ex_idx < 0) return 0;

    char matched[HYRX_EXCHANGE_MAX_RESULTS][128];
    uint32_t matched_count = hyrx_exchange_match(
        e->exchanges[ex_idx], msg->routing_key, matched, HYRX_EXCHANGE_MAX_RESULTS
    );
    if (matched_count == 0 || matched_count == 0xffffffffu) return 0;

    // Prepare every destination before mutating any queue. This gives publish
    // all-or-nothing semantics for capacity and allocation failures.
    hyrx_queue_t *destinations[HYRX_EXCHANGE_MAX_RESULTS];
    hyrx_message_t *copies[HYRX_EXCHANGE_MAX_RESULTS];
    for (uint32_t i = 0; i < matched_count; i++) {
        destinations[i] = NULL;
        copies[i] = NULL;
    }
    for (uint32_t i = 0; i < matched_count; i++) {
        int q_idx = hyrx_engine_find_queue(e, matched[i]);
        if (q_idx < 0) goto rollback;
        destinations[i] = e->queues[q_idx];
        if (hyrx_queue_total(destinations[i]) >= destinations[i]->capacity) goto rollback;
        copies[i] = hyrx_message_clone(msg);
        if (!copies[i]) goto rollback;
    }

    for (uint32_t i = 0; i < matched_count; i++) {
        if (!hyrx_queue_enqueue(destinations[i], copies[i])) {
            // No concurrent mutation is permitted. This defensive rollback
            // also protects callers if queue invariants change in future.
            for (uint32_t j = 0; j < i; j++) {
                destinations[j]->inbox_count--;
                hyrx_message_destroy(destinations[j]->inbox[destinations[j]->inbox_count]);
                destinations[j]->inbox[destinations[j]->inbox_count] = NULL;
            }
            for (uint32_t j = i; j < matched_count; j++) {
                if (copies[j]) hyrx_message_destroy(copies[j]);
            }
            return 0;
        }
        copies[i] = NULL; // queue owns this copy
    }
    if (e->messages_published != ~(uint64_t)0) e->messages_published++;
    return matched_count;

rollback:
    for (uint32_t i = 0; i < matched_count; i++) {
        if (copies[i]) hyrx_message_destroy(copies[i]);
    }
    return 0;
}

static inline uint32_t hyrx_engine_publish_to_queue(
    hyrx_engine_t *e, const hyrx_message_t *msg, const char *queue_name
) {
    if (!e || !msg || !queue_name) return 0;
    int q_idx = hyrx_engine_find_queue(e, queue_name);
    if (q_idx < 0) return 0;
    if (hyrx_queue_total(e->queues[q_idx]) >= e->queues[q_idx]->capacity) return 0;
    hyrx_message_t *copy = hyrx_message_clone(msg);
    if (!copy) return 0;
    if (!hyrx_queue_enqueue(e->queues[q_idx], copy)) {
        hyrx_message_destroy(copy);
        return 0;
    }
    if (e->messages_published != ~(uint64_t)0) e->messages_published++;
    return 1;
}

/// Atomically publish one message to an explicit set of queue destinations.
static inline uint32_t hyrx_engine_publish_to_queues(
    hyrx_engine_t *e, const hyrx_message_t *msg,
    const char *const *queue_names, uint32_t queue_count
) {
    if (!e || !msg || !queue_names || queue_count == 0 || queue_count > HYRX_ENGINE_MAX_QUEUES) return 0;
    hyrx_queue_t *destinations[HYRX_ENGINE_MAX_QUEUES] = {0};
    hyrx_message_t *copies[HYRX_ENGINE_MAX_QUEUES] = {0};
    uint32_t count = 0;
    for (uint32_t i = 0; i < queue_count; i++) {
        if (!queue_names[i] || queue_names[i][0] == '\0') goto rollback;
        int duplicate = 0;
        for (uint32_t j = 0; j < count; j++) {
            if (strcmp(destinations[j]->name, queue_names[i]) == 0) { duplicate = 1; break; }
        }
        if (duplicate) continue;
        int q_idx = hyrx_engine_find_queue(e, queue_names[i]);
        if (q_idx < 0) goto rollback;
        hyrx_queue_t *queue = e->queues[q_idx];
        if (hyrx_queue_total(queue) >= queue->capacity) goto rollback;
        destinations[count] = queue;
        copies[count] = hyrx_message_clone(msg);
        if (!copies[count]) goto rollback;
        count++;
    }
    if (count == 0) goto rollback;
    // All destinations and message clones are prepared before the first queue
    // mutation. With the engine's single-threaded operation contract, these
    // preflighted enqueue operations cannot subsequently fail.
    for (uint32_t i = 0; i < count; i++) {
        if (!hyrx_queue_enqueue(destinations[i], copies[i])) {
            // Defensive rollback for an invariant violation: remove the most
            // recently appended ready message from each already-mutated queue.
            for (uint32_t j = 0; j < i; j++) {
                hyrx_queue_t *queue = destinations[j];
                if (queue->inbox_count > 0 && queue->inbox[queue->inbox_count - 1] == copies[j]) {
                    queue->inbox[--queue->inbox_count] = NULL;
                } else if (queue->outbox_count > 0 && queue->outbox[queue->outbox_count - 1] == copies[j]) {
                    queue->outbox[--queue->outbox_count] = NULL;
                }
                hyrx_message_destroy(copies[j]);
            }
            for (uint32_t j = i; j < count; j++) if (copies[j]) hyrx_message_destroy(copies[j]);
            return 0;
        }
    }
    for (uint32_t i = 0; i < count; i++) copies[i] = NULL; // queues own all committed clones
    if (e->messages_published != ~(uint64_t)0) e->messages_published++;
    return count;

rollback:
    for (uint32_t i = 0; i < count; i++) if (copies[i]) hyrx_message_destroy(copies[i]);
    return 0;
}

static inline uint64_t hyrx_engine_consume(hyrx_engine_t *e, const char *queue_name) {
    if (!e || e->consumer_count >= HYRX_ENGINE_MAX_CONSUMERS || e->next_consumer_id == 0) return 0;
    if (hyrx_engine_find_queue(e, queue_name) < 0) return 0;

    uint32_t index = e->consumer_count;
    hyrx_consumer_t *c = &e->consumers[index];
    c->id = e->next_consumer_id;
    strncpy(c->queue_name, queue_name, sizeof(c->queue_name) - 1);
    c->prefetch = 256;
    c->outstanding = 0;
    if (!hyrx_engine_id_index_insert(e->consumer_index, HYRX_ENGINE_CONSUMER_INDEX_CAPACITY, c->id, index)) {
        *c = (hyrx_consumer_t){0};
        return 0;
    }
    e->consumer_count++;
    e->next_consumer_id++;
    return c->id;
}

static inline uint64_t hyrx_engine_next_message(hyrx_engine_t *e, uint64_t consumer_id) {
    int c_idx = hyrx_engine_find_consumer(e, consumer_id);
    if (c_idx < 0) return 0;
    int q_idx = hyrx_engine_find_queue(e, e->consumers[c_idx].queue_name);
    if (q_idx < 0) return 0;

    if (e->consumers[c_idx].outstanding >= e->consumers[c_idx].prefetch) return 0;
    uint64_t tag = hyrx_queue_dequeue_for_consumer(e->queues[q_idx], consumer_id);
    if (tag != 0) {
        if (e->messages_delivered != ~(uint64_t)0) e->messages_delivered++;
        e->consumers[c_idx].outstanding++;
    }
    return tag;
}

static inline const hyrx_message_t *hyrx_engine_get_delivery(
    const hyrx_engine_t *e, uint64_t consumer_id, uint64_t delivery_tag
) {
    int c_idx = hyrx_engine_find_consumer(e, consumer_id);
    if (c_idx < 0) return NULL;
    int q_idx = hyrx_engine_find_queue(e, e->consumers[c_idx].queue_name);
    if (q_idx < 0) return NULL;
    return hyrx_queue_get_message_for_consumer(e->queues[q_idx], delivery_tag, consumer_id);
}

static inline const uint8_t *hyrx_engine_read_payload(
    const hyrx_engine_t *e, uint64_t consumer_id, uint64_t delivery_tag, uint32_t *out_len
) {
    if (!out_len) return NULL;
    const hyrx_message_t *message = hyrx_engine_get_delivery(e, consumer_id, delivery_tag);
    if (!message) { *out_len = 0; return NULL; }
    return hyrx_message_payload(message, out_len);
}

static inline int hyrx_engine_acknowledge(hyrx_engine_t *e, uint64_t consumer_id, uint64_t delivery_tag) {
    int c_idx = hyrx_engine_find_consumer(e, consumer_id);
    if (c_idx < 0) return 0;
    int q_idx = hyrx_engine_find_queue(e, e->consumers[c_idx].queue_name);
    if (q_idx < 0) return 0;
    int result = hyrx_queue_acknowledge_for_consumer(e->queues[q_idx], delivery_tag, consumer_id);
    if (result) {
        if (e->messages_acknowledged != ~(uint64_t)0) e->messages_acknowledged++;
        if (e->consumers[c_idx].outstanding > 0) e->consumers[c_idx].outstanding--;
    }
    return result;
}

static inline int hyrx_engine_reject(hyrx_engine_t *e, uint64_t consumer_id, uint64_t delivery_tag) {
    int c_idx = hyrx_engine_find_consumer(e, consumer_id);
    if (c_idx < 0) return 0;
    int q_idx = hyrx_engine_find_queue(e, e->consumers[c_idx].queue_name);
    if (q_idx < 0) return 0;
    int result = hyrx_queue_reject_for_consumer(e->queues[q_idx], delivery_tag, consumer_id);
    if (result) {
        if (e->messages_rejected != ~(uint64_t)0) e->messages_rejected++;
        if (e->consumers[c_idx].outstanding > 0) e->consumers[c_idx].outstanding--;
    }
    return result;
}

static inline int hyrx_engine_discard(hyrx_engine_t *e, uint64_t consumer_id, uint64_t delivery_tag) {
    int c_idx = hyrx_engine_find_consumer(e, consumer_id);
    if (c_idx < 0) return 0;
    int q_idx = hyrx_engine_find_queue(e, e->consumers[c_idx].queue_name);
    if (q_idx < 0) return 0;
    int result = hyrx_queue_discard_for_consumer(e->queues[q_idx], delivery_tag, consumer_id);
    if (result) {
        if (e->messages_rejected != ~(uint64_t)0) e->messages_rejected++;
        if (e->consumers[c_idx].outstanding > 0) e->consumers[c_idx].outstanding--;
    }
    return result;
}

static inline int hyrx_engine_unregister_consumer(hyrx_engine_t *e, uint64_t consumer_id) {
    if (!e) return 0;
    int c_idx = hyrx_engine_find_consumer(e, consumer_id);
    if (c_idx < 0) return 0;
    int q_idx = hyrx_engine_find_queue(e, e->consumers[c_idx].queue_name);
    if (q_idx >= 0) hyrx_queue_requeue_consumer(e->queues[q_idx], consumer_id);
    hyrx_engine_id_index_remove(e->consumer_index, HYRX_ENGINE_CONSUMER_INDEX_CAPACITY, consumer_id);
    for (uint32_t i = (uint32_t)c_idx; i < e->consumer_count - 1; i++) {
        e->consumers[i] = e->consumers[i + 1];
        hyrx_engine_id_index_update(e->consumer_index, HYRX_ENGINE_CONSUMER_INDEX_CAPACITY,
            e->consumers[i].id, i);
    }
    e->consumer_count--;
    e->consumers[e->consumer_count] = (hyrx_consumer_t){0};
    return 1;
}

static inline hyrx_engine_stats_t hyrx_engine_stats(const hyrx_engine_t *e) {
    hyrx_engine_stats_t s = {0};
    if (!e) return s;
    s.messages_published = e->messages_published;
    s.messages_delivered = e->messages_delivered;
    s.messages_acknowledged = e->messages_acknowledged;
    s.messages_rejected = e->messages_rejected;
    s.active_queues = e->queue_count;
    s.active_consumers = e->consumer_count;
    return s;
}

#endif // HYRX_ENGINE_H
