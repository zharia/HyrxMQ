#include "engine.h"
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#define MQ_COUNT 2u
#define MQ_CAPACITY 8u
#define MQ_MAX_CONSUMERS 4u
#define MQ_MAX_OPERATIONS 256u

typedef struct { uint64_t id; uint32_t deliveries; } mq_message_t;
typedef struct { uint64_t tag, consumer_id; mq_message_t message; } mq_delivery_t;
typedef struct { uint64_t id; uint32_t queue_index, prefetch, outstanding; } mq_consumer_t;
typedef struct {
    mq_message_t ready[MQ_CAPACITY];
    uint32_t ready_count;
    mq_delivery_t unacked[MQ_CAPACITY];
    uint32_t unacked_count;
    uint64_t next_tag;
} mq_queue_model_t;
typedef struct {
    mq_queue_model_t queues[MQ_COUNT];
    mq_consumer_t consumers[MQ_MAX_CONSUMERS];
    uint32_t consumer_count;
    uint64_t next_message_id;
    uint64_t published, delivered, acknowledged, rejected;
} mq_model_t;

static void remove_ready(mq_queue_model_t *q, uint32_t at) {
    for (uint32_t i = at; i + 1u < q->ready_count; i++) q->ready[i] = q->ready[i + 1u];
    q->ready_count--;
}
static void remove_unacked(mq_queue_model_t *q, uint32_t at) {
    for (uint32_t i = at; i + 1u < q->unacked_count; i++) q->unacked[i] = q->unacked[i + 1u];
    q->unacked_count--;
}
static void remove_consumer(mq_model_t *m, uint32_t at) {
    for (uint32_t i = at; i + 1u < m->consumer_count; i++) m->consumers[i] = m->consumers[i + 1u];
    m->consumer_count--;
}
static uint32_t total(const mq_queue_model_t *q) { return q->ready_count + q->unacked_count; }

static int check_model(const hyrx_engine_t *engine, const mq_model_t *m) {
    if (!engine || engine->queue_count != MQ_COUNT || engine->consumer_count != m->consumer_count) return 0;
    for (uint32_t qi = 0; qi < MQ_COUNT; qi++) {
        const hyrx_queue_t *actual = engine->queues[qi];
        const mq_queue_model_t *expected = &m->queues[qi];
        if (!actual || hyrx_queue_total(actual) != total(expected) ||
            actual->unacked_count != expected->unacked_count || total(expected) > MQ_CAPACITY) return 0;
        if (actual->unacked_head_tag != (expected->unacked_count ? expected->unacked[0].tag : 0) ||
            actual->unacked_tail_tag != (expected->unacked_count ? expected->unacked[expected->unacked_count - 1].tag : 0)) return 0;
        for (uint32_t di = 0; di < expected->unacked_count; di++) {
            const mq_delivery_t *want = &expected->unacked[di];
            // Physical unacked slots are swap-removed; reference order is
            // logical delivery order. Compare each expected tag via the index.
            int actual_index = hyrx_queue_find_unacked(actual, want->tag);
            if (actual_index < 0) return 0;
            const hyrx_unacked_entry_t *got = &actual->unacked[actual_index];
            uint64_t expected_prev = di ? expected->unacked[di - 1].tag : 0;
            uint64_t expected_next = di + 1 < expected->unacked_count ? expected->unacked[di + 1].tag : 0;
            if (got->delivery_tag != want->tag || got->consumer_id != want->consumer_id ||
                got->order_prev_tag != expected_prev || got->order_next_tag != expected_next ||
                !got->msg || got->msg->message_id != want->message.id ||
                got->msg->delivery_count != want->message.deliveries) return 0;
            uint32_t ci = 0;
            while (ci < m->consumer_count &&
                   (m->consumers[ci].id != want->consumer_id ||
                    m->consumers[ci].queue_index != qi)) ci++;
            if (ci == m->consumer_count) return 0;
        }
    }
    for (uint32_t ci = 0; ci < m->consumer_count; ci++) {
        const mq_consumer_t *want = &m->consumers[ci];
        int index = hyrx_engine_find_consumer(engine, want->id);
        if (index < 0) return 0;
        const hyrx_consumer_t *got = &engine->consumers[index];
        if (strcmp(got->queue_name, want->queue_index ? "mq-q1" : "mq-q0") != 0 ||
            got->prefetch != want->prefetch || got->outstanding != want->outstanding) return 0;
        uint32_t count = 0;
        for (uint32_t di = 0; di < m->queues[want->queue_index].unacked_count; di++) {
            if (m->queues[want->queue_index].unacked[di].consumer_id == want->id) count++;
        }
        if (count != want->outstanding || count > want->prefetch) return 0;
    }
    hyrx_engine_stats_t stats = hyrx_engine_stats(engine);
    return stats.messages_published == m->published &&
        stats.messages_delivered == m->delivered &&
        stats.messages_acknowledged == m->acknowledged &&
        stats.messages_rejected == m->rejected &&
        stats.active_queues == MQ_COUNT && stats.active_consumers == m->consumer_count;
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    if (!data || size == 0) return 0;
    hyrx_engine_t *engine = hyrx_engine_create_with_capacity(MQ_CAPACITY);
    if (!engine) return 0;
    if (!hyrx_engine_declare_queue(engine, "mq-q0") ||
        !hyrx_engine_declare_queue(engine, "mq-q1") ||
        !hyrx_engine_bind_queue(engine, "mq-q0", "amq.fanout", "") ||
        !hyrx_engine_bind_queue(engine, "mq-q1", "amq.fanout", "")) {
        hyrx_engine_destroy(engine);
        return 0;
    }

    mq_model_t model = {0};
    model.next_message_id = 1;
    model.queues[0].next_tag = 1;
    model.queues[1].next_tag = 1;
    size_t operations = size / 4u;
    if (operations > MQ_MAX_OPERATIONS) operations = MQ_MAX_OPERATIONS;

    for (size_t op = 0; op < operations; op++) {
        const uint8_t *v = data + op * 4u;
        uint32_t qi = v[1] % MQ_COUNT;
        uint32_t ci = model.consumer_count ? v[2] % model.consumer_count : 0u;
        mq_queue_model_t *q = &model.queues[qi];

        switch (v[0] % 7u) {
            case 0: { /* Direct publication to one of two independently ordered queues. */
                uint64_t id = model.next_message_id++;
                uint8_t payload[8];
                memcpy(payload, &id, sizeof(id));
                hyrx_message_t *msg = hyrx_message_create("mq.event", payload, sizeof(payload));
                if (!msg) __builtin_trap();
                msg->message_id = id;
                uint32_t actual = hyrx_engine_publish_to_queue(
                    engine, msg, qi ? "mq-q1" : "mq-q0");
                hyrx_message_destroy(msg);
                if (total(q) < MQ_CAPACITY) {
                    if (actual != 1u) __builtin_trap();
                    q->ready[q->ready_count++] = (mq_message_t){id, 0};
                    model.published++;
                } else if (actual != 0u) __builtin_trap();
                break;
            }
            case 1: { /* Atomic fanout to both queues; each destination has its own FIFO. */
                uint64_t id = model.next_message_id++;
                uint8_t payload[8];
                memcpy(payload, &id, sizeof(id));
                hyrx_message_t *msg = hyrx_message_create("mq.event", payload, sizeof(payload));
                if (!msg) __builtin_trap();
                msg->message_id = id;
                uint32_t actual = hyrx_engine_publish(engine, msg, "amq.fanout");
                hyrx_message_destroy(msg);
                int can_publish = total(&model.queues[0]) < MQ_CAPACITY &&
                    total(&model.queues[1]) < MQ_CAPACITY;
                if (can_publish) {
                    if (actual != 2u) __builtin_trap();
                    for (uint32_t dest = 0; dest < MQ_COUNT; dest++) {
                        mq_queue_model_t *target = &model.queues[dest];
                        target->ready[target->ready_count++] = (mq_message_t){id, 0};
                    }
                    model.published++;
                } else if (actual != 0u) __builtin_trap();
                break;
            }
            case 2: { /* Create a consumer attached to the selected queue. */
                if (model.consumer_count < MQ_MAX_CONSUMERS) {
                    uint64_t id = hyrx_engine_consume(engine, qi ? "mq-q1" : "mq-q0");
                    if (!id) __builtin_trap();
                    uint32_t prefetch = 1u + (v[3] % 4u);
                    int actual_index = hyrx_engine_find_consumer(engine, id);
                    if (actual_index < 0) __builtin_trap();
                    engine->consumers[actual_index].prefetch = prefetch;
                    model.consumers[model.consumer_count++] =
                        (mq_consumer_t){id, qi, prefetch, 0};
                }
                break;
            }
            case 3: { /* Compare delivery with the selected consumer's queue head. */
                if (model.consumer_count) {
                    mq_consumer_t *consumer = &model.consumers[ci];
                    mq_queue_model_t *target = &model.queues[consumer->queue_index];
                    uint64_t expected_tag = 0;
                    if (consumer->outstanding < consumer->prefetch && target->ready_count) {
                        expected_tag = target->next_tag++;
                    }
                    uint64_t actual_tag = hyrx_engine_next_message(engine, consumer->id);
                    if (actual_tag != expected_tag) __builtin_trap();
                    if (expected_tag) {
                        mq_message_t message = target->ready[0];
                        remove_ready(target, 0);
                        message.deliveries++;
                        const hyrx_message_t *envelope =
                            hyrx_engine_get_delivery(engine, consumer->id, expected_tag);
                        uint32_t length = 0;
                        const uint8_t *bytes = hyrx_engine_read_payload(
                            engine, consumer->id, expected_tag, &length);
                        uint64_t id = 0;
                        if (!envelope || !bytes || length != sizeof(id)) __builtin_trap();
                        memcpy(&id, bytes, sizeof(id));
                        if (id != message.id || envelope->message_id != message.id ||
                            envelope->delivery_count != message.deliveries) __builtin_trap();
                        target->unacked[target->unacked_count++] =
                            (mq_delivery_t){expected_tag, consumer->id, message};
                        consumer->outstanding++;
                        model.delivered++;
                    }
                }
                break;
            }
            case 4: { /* Settlement against the correct queue and delivery owner. */
                if (q->unacked_count) {
                    uint32_t di = v[3] % q->unacked_count;
                    mq_delivery_t delivery = q->unacked[di];
                    uint64_t caller = (v[0] & 0x80u) ? delivery.consumer_id : UINT64_MAX;
                    int valid = caller == delivery.consumer_id;
                    int ack = (v[0] & 0x40u) != 0;
                    int actual = ack ? hyrx_engine_acknowledge(engine, caller, delivery.tag)
                                     : hyrx_engine_reject(engine, caller, delivery.tag);
                    if (actual != valid) __builtin_trap();
                    if (valid) {
                        uint32_t owner = 0;
                        while (owner < model.consumer_count &&
                               model.consumers[owner].id != caller) owner++;
                        if (owner == model.consumer_count || !model.consumers[owner].outstanding) __builtin_trap();
                        model.consumers[owner].outstanding--;
                        remove_unacked(q, di);
                        if (ack) model.acknowledged++;
                        else {
                            if (q->ready_count >= MQ_CAPACITY) __builtin_trap();
                            q->ready[q->ready_count++] = delivery.message;
                            model.rejected++;
                        }
                    }
                } else {
                    if (hyrx_engine_acknowledge(engine, UINT64_MAX, UINT64_MAX) ||
                        hyrx_engine_reject(engine, UINT64_MAX, UINT64_MAX)) __builtin_trap();
                }
                break;
            }
            case 5: { /* Cancel a consumer and append its deliveries to that queue's FIFO. */
                if (model.consumer_count) {
                    uint32_t owner_index = ci;
                    mq_consumer_t consumer = model.consumers[owner_index];
                    mq_queue_model_t *target = &model.queues[consumer.queue_index];
                    mq_message_t pending[MQ_CAPACITY];
                    uint32_t pending_count = 0, at = 0;
                    while (at < target->unacked_count) {
                        if (target->unacked[at].consumer_id == consumer.id) {
                            pending[pending_count++] = target->unacked[at].message;
                            remove_unacked(target, at);
                        } else at++;
                    }
                    if (!hyrx_engine_unregister_consumer(engine, consumer.id)) __builtin_trap();
                    if (target->ready_count + pending_count > MQ_CAPACITY) __builtin_trap();
                    for (uint32_t i = 0; i < pending_count; i++) {
                        target->ready[target->ready_count++] = pending[i];
                    }
                    remove_consumer(&model, owner_index);
                }
                break;
            }
            case 6: /* Invalid consumer/tag must not mutate either destination queue. */
                if (hyrx_engine_next_message(engine, UINT64_MAX) != 0u ||
                    hyrx_engine_acknowledge(engine, UINT64_MAX, UINT64_MAX) != 0 ||
                    hyrx_engine_reject(engine, UINT64_MAX, UINT64_MAX) != 0) __builtin_trap();
                break;
        }
        if (!check_model(engine, &model)) __builtin_trap();
    }
    hyrx_engine_destroy(engine);
    return 0;
}
