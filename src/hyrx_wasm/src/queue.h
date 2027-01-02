/// Hyrx WASM — Queue: bounded FIFO with delivery tracking.
///
/// Mirrors src/hyrx/core/queue.mojo.
/// Two-stack queue for FIFO ordering (inbox → outbox).

#ifndef HYRX_QUEUE_H
#define HYRX_QUEUE_H

#include "message.h"

#define HYRX_QUEUE_MAX_MESSAGES 65536

typedef struct {
    hyrx_message_t *msg;
    uint64_t delivery_tag;
    uint64_t consumer_id;
    uint64_t order_prev_tag;
    uint64_t order_next_tag;
} hyrx_unacked_entry_t;

typedef struct {
    uint64_t delivery_tag;
    uint32_t index_plus_one; // 0 = empty; 0xffffffffu = tombstone; otherwise index + 1
} hyrx_unacked_index_entry_t;

typedef struct {
    char name[128];
    uint32_t capacity;

    // Arrays are sized to the configured capacity rather than the global maximum.
    hyrx_message_t **inbox;
    uint32_t inbox_count;

    hyrx_message_t **outbox;
    uint32_t outbox_count;

    hyrx_unacked_entry_t *unacked;
    uint32_t unacked_count;
    hyrx_unacked_index_entry_t *unacked_index;
    uint32_t unacked_index_capacity;
    uint64_t unacked_head_tag;
    uint64_t unacked_tail_tag;

    uint64_t next_delivery_tag;
} hyrx_queue_t;

/// Create a queue.
static inline hyrx_queue_t *hyrx_queue_create(const char *name, uint32_t capacity) {
    if (!name || strlen(name) >= sizeof(((hyrx_queue_t *)0)->name)) return NULL;
    uint32_t actual_capacity = capacity > 0 ? capacity : 1024;
    if (actual_capacity > HYRX_QUEUE_MAX_MESSAGES) return NULL;

    hyrx_queue_t *q = (hyrx_queue_t *)calloc(1, sizeof(hyrx_queue_t));
    if (!q) return NULL;
    strncpy(q->name, name, sizeof(q->name) - 1);
    q->capacity = actual_capacity;
    q->inbox = (hyrx_message_t **)calloc(actual_capacity, sizeof(hyrx_message_t *));
    q->outbox = (hyrx_message_t **)calloc(actual_capacity, sizeof(hyrx_message_t *));
    q->unacked = (hyrx_unacked_entry_t *)calloc(actual_capacity, sizeof(hyrx_unacked_entry_t));
    uint32_t index_capacity = 16;
    while (index_capacity < actual_capacity * 2u) index_capacity <<= 1;
    q->unacked_index = (hyrx_unacked_index_entry_t *)calloc(index_capacity, sizeof(hyrx_unacked_index_entry_t));
    q->unacked_index_capacity = index_capacity;
    if (!q->inbox || !q->outbox || !q->unacked || !q->unacked_index) {
        free(q->inbox);
        free(q->outbox);
        free(q->unacked);
        free(q->unacked_index);
        free(q);
        return NULL;
    }
    q->next_delivery_tag = 1; // Zero is reserved to mean no delivery.
    return q;
}

/// Destroy a queue and all its messages.
static inline void hyrx_queue_destroy(hyrx_queue_t *q) {
    if (!q) return;
    for (uint32_t i = 0; i < q->inbox_count; i++) hyrx_message_destroy(q->inbox[i]);
    for (uint32_t i = 0; i < q->outbox_count; i++) hyrx_message_destroy(q->outbox[i]);
    for (uint32_t i = 0; i < q->unacked_count; i++) hyrx_message_destroy(q->unacked[i].msg);
    free(q->inbox);
    free(q->outbox);
    free(q->unacked);
    free(q->unacked_index);
    free(q);
}

static inline uint32_t hyrx_queue_total(const hyrx_queue_t *q) {
    return q ? q->inbox_count + q->outbox_count + q->unacked_count : 0;
}

/// Reverse inbox into outbox (FIFO transfer).
static inline void hyrx_queue_transfer(hyrx_queue_t *q) {
    if (!q) return;
    while (q->inbox_count > 0) {
        q->outbox[q->outbox_count++] = q->inbox[--q->inbox_count];
    }
}

/// Enqueue a message. Returns 1 on success, 0 if full.
static inline int hyrx_queue_enqueue(hyrx_queue_t *q, hyrx_message_t *msg) {
    if (!q || !msg) return 0;
    if (hyrx_queue_total(q) >= q->capacity) return 0;
    q->inbox[q->inbox_count++] = msg;
    return 1;
}

static inline uint32_t hyrx_queue_hash_delivery_tag(uint64_t tag, uint32_t mask) {
    tag ^= tag >> 30;
    tag *= 0xbf58476d1ce4e5b9ULL;
    tag ^= tag >> 27;
    tag *= 0x94d049bb133111ebULL;
    tag ^= tag >> 31;
    return (uint32_t)tag & mask;
}

static inline int hyrx_queue_unacked_index_find_slot(
    const hyrx_queue_t *q, uint64_t tag, uint32_t *out_slot
) {
    if (!q || !out_slot || tag == 0 || !q->unacked_index || q->unacked_index_capacity == 0) return 0;
    uint32_t mask = q->unacked_index_capacity - 1;
    uint32_t slot = hyrx_queue_hash_delivery_tag(tag, mask);
    for (uint32_t probe = 0; probe < q->unacked_index_capacity; probe++) {
        const hyrx_unacked_index_entry_t *entry = &q->unacked_index[slot];
        if (entry->index_plus_one == 0) { *out_slot = slot; return 1; }
        if (entry->index_plus_one != 0xffffffffu && entry->delivery_tag == tag) {
            *out_slot = slot;
            return 2;
        }
        slot = (slot + 1) & mask;
    }
    return 0;
}

static inline int hyrx_queue_unacked_index_insert(hyrx_queue_t *q, uint64_t tag, uint32_t index) {
    if (!q || tag == 0 || index == 0xffffffffu) return 0;
    uint32_t mask = q->unacked_index_capacity - 1;
    uint32_t slot = hyrx_queue_hash_delivery_tag(tag, mask);
    uint32_t tombstone = 0xffffffffu;
    for (uint32_t probe = 0; probe < q->unacked_index_capacity; probe++) {
        hyrx_unacked_index_entry_t *entry = &q->unacked_index[slot];
        if (entry->index_plus_one == 0xffffffffu && tombstone == 0xffffffffu) tombstone = slot;
        if (entry->index_plus_one == 0) {
            if (tombstone != 0xffffffffu) entry = &q->unacked_index[tombstone];
            entry->delivery_tag = tag;
            entry->index_plus_one = index + 1;
            return 1;
        }
        if (entry->index_plus_one != 0xffffffffu && entry->delivery_tag == tag) return 0;
        slot = (slot + 1) & mask;
    }
    if (tombstone != 0xffffffffu) {
        hyrx_unacked_index_entry_t *entry = &q->unacked_index[tombstone];
        entry->delivery_tag = tag;
        entry->index_plus_one = index + 1;
        return 1;
    }
    return 0;
}

static inline int hyrx_queue_unacked_index_lookup(const hyrx_queue_t *q, uint64_t tag) {
    uint32_t slot = 0;
    if (hyrx_queue_unacked_index_find_slot(q, tag, &slot) != 2) return -1;
    uint32_t index_plus_one = q->unacked_index[slot].index_plus_one;
    if (index_plus_one == 0 || index_plus_one == 0xffffffffu) return -1;
    uint32_t index = index_plus_one - 1;
    if (index >= q->unacked_count || q->unacked[index].delivery_tag != tag) return -1;
    return (int)index;
}

static inline void hyrx_queue_unacked_index_update(hyrx_queue_t *q, uint64_t tag, uint32_t index) {
    uint32_t slot = 0;
    if (hyrx_queue_unacked_index_find_slot(q, tag, &slot) == 2) q->unacked_index[slot].index_plus_one = index + 1;
}

static inline void hyrx_queue_unacked_index_remove(hyrx_queue_t *q, uint64_t tag) {
    uint32_t slot = 0;
    if (hyrx_queue_unacked_index_find_slot(q, tag, &slot) == 2) {
        q->unacked_index[slot].index_plus_one = 0xffffffffu;
    }
}

/// Remove one unacked row. Physical storage uses swap-removal; logical
/// delivery-order links are keyed by tags and remain stable.
static inline hyrx_unacked_entry_t hyrx_queue_unacked_remove_at(hyrx_queue_t *q, uint32_t index) {
    hyrx_unacked_entry_t removed = {0};
    if (!q || index >= q->unacked_count) return removed;
    removed = q->unacked[index];
    if (removed.order_prev_tag) {
        int previous = hyrx_queue_unacked_index_lookup(q, removed.order_prev_tag);
        if (previous >= 0) q->unacked[previous].order_next_tag = removed.order_next_tag;
    } else q->unacked_head_tag = removed.order_next_tag;
    if (removed.order_next_tag) {
        int next = hyrx_queue_unacked_index_lookup(q, removed.order_next_tag);
        if (next >= 0) q->unacked[next].order_prev_tag = removed.order_prev_tag;
    } else q->unacked_tail_tag = removed.order_prev_tag;
    hyrx_queue_unacked_index_remove(q, removed.delivery_tag);
    uint32_t last = q->unacked_count - 1;
    if (index != last) {
        q->unacked[index] = q->unacked[last];
        hyrx_queue_unacked_index_update(q, q->unacked[index].delivery_tag, index);
    }
    q->unacked[last] = (hyrx_unacked_entry_t){0};
    q->unacked_count--;
    if (q->unacked_count == 0) q->unacked_head_tag = q->unacked_tail_tag = 0;
    return removed;
}

/// Dequeue next message (move to unacked). Returns delivery tag, or 0 if empty.
static inline uint64_t hyrx_queue_dequeue_for_consumer(hyrx_queue_t *q, uint64_t consumer_id) {
    if (!q || q->next_delivery_tag == 0) return 0; // Exhausted without reusing the no-delivery sentinel.
    if (q->outbox_count == 0) hyrx_queue_transfer(q);
    if (q->outbox_count == 0) return 0;

    hyrx_message_t *msg = q->outbox[--q->outbox_count];
    if (msg->delivery_count < 0xffffffffu) msg->delivery_count++;
    uint64_t tag = q->next_delivery_tag++;

    uint32_t index = q->unacked_count;
    q->unacked[index].msg = msg;
    q->unacked[index].delivery_tag = tag;
    q->unacked[index].consumer_id = consumer_id;
    q->unacked[index].order_prev_tag = q->unacked_tail_tag;
    q->unacked[index].order_next_tag = 0;
    if (!hyrx_queue_unacked_index_insert(q, tag, index)) {
        q->outbox[q->outbox_count++] = msg;
        q->unacked[index] = (hyrx_unacked_entry_t){0};
        return 0;
    }
    if (q->unacked_tail_tag) {
        int previous = hyrx_queue_unacked_index_lookup(q, q->unacked_tail_tag);
        if (previous < 0) {
            hyrx_queue_unacked_index_remove(q, tag);
            q->outbox[q->outbox_count++] = msg;
            q->unacked[index] = (hyrx_unacked_entry_t){0};
            return 0;
        }
        q->unacked[previous].order_next_tag = tag;
    } else q->unacked_head_tag = tag;
    q->unacked_tail_tag = tag;
    q->unacked_count++;

    return tag;
}

/// Dequeue without an engine consumer identity (for direct queue use/tests).
static inline uint64_t hyrx_queue_dequeue(hyrx_queue_t *q) {
    return hyrx_queue_dequeue_for_consumer(q, 0);
}

/// Find unacked index by delivery tag. Returns -1 if not found.
static inline int hyrx_queue_find_unacked(const hyrx_queue_t *q, uint64_t tag) {
    return hyrx_queue_unacked_index_lookup(q, tag);
}

/// Read payload of an unacked message.
static inline const uint8_t *hyrx_queue_read_payload(
    const hyrx_queue_t *q, uint64_t delivery_tag, uint32_t *out_len
) {
    if (!out_len) return NULL;
    int idx = hyrx_queue_find_unacked(q, delivery_tag);
    if (idx < 0) { *out_len = 0; return NULL; }
    return hyrx_message_payload(q->unacked[idx].msg, out_len);
}

/// Read payload only when the delivery belongs to the requesting consumer.
static inline const uint8_t *hyrx_queue_read_payload_for_consumer(
    const hyrx_queue_t *q, uint64_t delivery_tag, uint64_t consumer_id, uint32_t *out_len
) {
    if (!out_len) return NULL;
    int idx = hyrx_queue_find_unacked(q, delivery_tag);
    if (idx < 0 || q->unacked[idx].consumer_id != consumer_id) {
        *out_len = 0;
        return NULL;
    }
    return hyrx_message_payload(q->unacked[idx].msg, out_len);
}

/// Return the delivered message envelope only to its owning consumer.
static inline const hyrx_message_t *hyrx_queue_get_message_for_consumer(
    const hyrx_queue_t *q, uint64_t delivery_tag, uint64_t consumer_id
) {
    int idx = hyrx_queue_find_unacked(q, delivery_tag);
    if (idx < 0 || q->unacked[idx].consumer_id != consumer_id) return NULL;
    return q->unacked[idx].msg;
}

/// Acknowledge a delivery. Returns 1 if found.
static inline int hyrx_queue_acknowledge_for_consumer(hyrx_queue_t *q, uint64_t delivery_tag, uint64_t consumer_id) {
    int idx = hyrx_queue_find_unacked(q, delivery_tag);
    if (idx < 0 || q->unacked[idx].consumer_id != consumer_id) return 0;
    hyrx_unacked_entry_t removed = hyrx_queue_unacked_remove_at(q, (uint32_t)idx);
    hyrx_message_destroy(removed.msg);
    return 1;
}

/// Reject a delivery (requeue). Returns 1 if found.
static inline int hyrx_queue_reject_for_consumer(hyrx_queue_t *q, uint64_t delivery_tag, uint64_t consumer_id) {
    int idx = hyrx_queue_find_unacked(q, delivery_tag);
    if (idx < 0 || q->unacked[idx].consumer_id != consumer_id) return 0;
    hyrx_unacked_entry_t removed = hyrx_queue_unacked_remove_at(q, (uint32_t)idx, 0);
    // Requeue to inbox. Message ordering is governed by the ready FIFO, not the
    // internal order of the unacked table.
    q->inbox[q->inbox_count++] = removed.msg;
    return 1;
}

/// Discard a delivery without requeueing (AMQP reject/requeue=false).
static inline int hyrx_queue_discard_for_consumer(hyrx_queue_t *q, uint64_t delivery_tag, uint64_t consumer_id) {
    int idx = hyrx_queue_find_unacked(q, delivery_tag);
    if (idx < 0 || q->unacked[idx].consumer_id != consumer_id) return 0;
    hyrx_unacked_entry_t removed = hyrx_queue_unacked_remove_at(q, (uint32_t)idx, 0);
    hyrx_message_destroy(removed.msg);
    return 1;
}

/// Acknowledge a direct-queue delivery (consumer identity zero).
static inline int hyrx_queue_acknowledge(hyrx_queue_t *q, uint64_t delivery_tag) {
    return hyrx_queue_acknowledge_for_consumer(q, delivery_tag, 0);
}

/// Reject a direct-queue delivery (consumer identity zero).
static inline int hyrx_queue_reject(hyrx_queue_t *q, uint64_t delivery_tag) {
    return hyrx_queue_reject_for_consumer(q, delivery_tag, 0);
}

/// Requeue every outstanding delivery owned by a consumer.
/// Preserve the relative delivery order while appending the redelivery batch
/// to the inbox. Ready messages already waiting remain ahead of this batch.
static inline uint32_t hyrx_queue_requeue_consumer(hyrx_queue_t *q, uint64_t consumer_id) {
    if (!q || consumer_id == 0) return 0;
    uint32_t requeued = 0;
    uint64_t tag = q->unacked_head_tag;
    while (tag) {
        int index = hyrx_queue_find_unacked(q, tag);
        if (index < 0) break;
        uint64_t next_tag = q->unacked[index].order_next_tag;
        if (q->unacked[index].consumer_id == consumer_id) {
            hyrx_unacked_entry_t removed = hyrx_queue_unacked_remove_at(q, (uint32_t)index);
            q->inbox[q->inbox_count++] = removed.msg;
            requeued++;
        }
        tag = next_tag;
    }
    return requeued;
}

/// Purge ready messages without touching deliveries already in flight.
static inline uint32_t hyrx_queue_purge(hyrx_queue_t *q) {
    if (!q) return 0;
    uint32_t purged = q->inbox_count + q->outbox_count;
    for (uint32_t i = 0; i < q->inbox_count; i++) hyrx_message_destroy(q->inbox[i]);
    for (uint32_t i = 0; i < q->outbox_count; i++) hyrx_message_destroy(q->outbox[i]);
    q->inbox_count = 0;
    q->outbox_count = 0;
    return purged;
}

/// Ready depth (inbox + outbox).
static inline uint32_t hyrx_queue_depth(const hyrx_queue_t *q) {
    return q->inbox_count + q->outbox_count;
}

#endif // HYRX_QUEUE_H
