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
} hyrx_unacked_entry_t;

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
    if (!q->inbox || !q->outbox || !q->unacked) {
        free(q->inbox);
        free(q->outbox);
        free(q->unacked);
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

/// Dequeue next message (move to unacked). Returns delivery tag, or 0 if empty.
static inline uint64_t hyrx_queue_dequeue_for_consumer(hyrx_queue_t *q, uint64_t consumer_id) {
    if (!q || q->next_delivery_tag == 0) return 0; // Exhausted without reusing the no-delivery sentinel.
    if (q->outbox_count == 0) hyrx_queue_transfer(q);
    if (q->outbox_count == 0) return 0;

    hyrx_message_t *msg = q->outbox[--q->outbox_count];
    if (msg->delivery_count < 0xffffffffu) msg->delivery_count++;
    uint64_t tag = q->next_delivery_tag++;

    q->unacked[q->unacked_count].msg = msg;
    q->unacked[q->unacked_count].delivery_tag = tag;
    q->unacked[q->unacked_count].consumer_id = consumer_id;
    q->unacked_count++;

    return tag;
}

/// Dequeue without an engine consumer identity (for direct queue use/tests).
static inline uint64_t hyrx_queue_dequeue(hyrx_queue_t *q) {
    return hyrx_queue_dequeue_for_consumer(q, 0);
}

/// Find unacked index by delivery tag. Returns -1 if not found.
static inline int hyrx_queue_find_unacked(const hyrx_queue_t *q, uint64_t tag) {
    if (!q) return -1;
    for (uint32_t i = 0; i < q->unacked_count; i++) {
        if (q->unacked[i].delivery_tag == tag) return (int)i;
    }
    return -1;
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
    hyrx_message_destroy(q->unacked[idx].msg);
    // Shift remaining entries.
    for (uint32_t i = (uint32_t)idx; i < q->unacked_count - 1; i++) {
        q->unacked[i] = q->unacked[i + 1];
    }
    q->unacked_count--;
    return 1;
}

/// Reject a delivery (requeue). Returns 1 if found.
static inline int hyrx_queue_reject_for_consumer(hyrx_queue_t *q, uint64_t delivery_tag, uint64_t consumer_id) {
    int idx = hyrx_queue_find_unacked(q, delivery_tag);
    if (idx < 0 || q->unacked[idx].consumer_id != consumer_id) return 0;
    hyrx_message_t *msg = q->unacked[idx].msg;
    // Shift unacked.
    for (uint32_t i = (uint32_t)idx; i < q->unacked_count - 1; i++) {
        q->unacked[i] = q->unacked[i + 1];
    }
    q->unacked_count--;
    // Requeue to inbox.
    q->inbox[q->inbox_count++] = msg;
    return 1;
}

/// Discard a delivery without requeueing (AMQP reject/requeue=false).
static inline int hyrx_queue_discard_for_consumer(hyrx_queue_t *q, uint64_t delivery_tag, uint64_t consumer_id) {
    int idx = hyrx_queue_find_unacked(q, delivery_tag);
    if (idx < 0 || q->unacked[idx].consumer_id != consumer_id) return 0;
    hyrx_message_destroy(q->unacked[idx].msg);
    for (uint32_t i = (uint32_t)idx; i < q->unacked_count - 1; i++) q->unacked[i] = q->unacked[i + 1];
    q->unacked_count--;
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
    uint32_t i = 0;
    while (i < q->unacked_count) {
        if (q->unacked[i].consumer_id != consumer_id) {
            i++;
            continue;
        }

        hyrx_message_t *msg = q->unacked[i].msg;
        for (uint32_t j = i; j < q->unacked_count - 1; j++) {
            q->unacked[j] = q->unacked[j + 1];
        }
        q->unacked_count--;
        q->inbox[q->inbox_count++] = msg;
        requeued++;
        // Do not advance i: the next unacked entry shifted into this slot.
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
