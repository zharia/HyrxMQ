#include "engine.h"
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#define MODEL_CAPACITY 8u
#define MODEL_MAX_CONSUMERS 4u
#define MODEL_MAX_OPERATIONS 256u

typedef struct {
    uint64_t id;
    uint32_t deliveries;
} model_message_t;

typedef struct {
    uint64_t tag;
    uint64_t consumer_id;
    model_message_t message;
} model_delivery_t;

typedef struct {
    uint64_t id;
    uint32_t prefetch;
    uint32_t outstanding;
} model_consumer_t;

typedef struct {
    model_message_t ready[MODEL_CAPACITY];
    uint32_t ready_count;
    model_delivery_t unacked[MODEL_CAPACITY];
    uint32_t unacked_count;
    model_consumer_t consumers[MODEL_MAX_CONSUMERS];
    uint32_t consumer_count;
    uint64_t next_message_id;
    uint64_t next_delivery_tag;
    uint64_t published;
    uint64_t delivered;
    uint64_t acknowledged;
    uint64_t rejected;
} reference_model_t;

static void remove_ready(reference_model_t *model, uint32_t index) {
    for (uint32_t i = index; i + 1u < model->ready_count; i++) {
        model->ready[i] = model->ready[i + 1u];
    }
    model->ready_count--;
}

static void remove_unacked(reference_model_t *model, uint32_t index) {
    for (uint32_t i = index; i + 1u < model->unacked_count; i++) {
        model->unacked[i] = model->unacked[i + 1u];
    }
    model->unacked_count--;
}

static void remove_consumer(reference_model_t *model, uint32_t index) {
    for (uint32_t i = index; i + 1u < model->consumer_count; i++) {
        model->consumers[i] = model->consumers[i + 1u];
    }
    model->consumer_count--;
}

static int check_model(const hyrx_engine_t *engine, const reference_model_t *model) {
    if (!engine || engine->queue_count != 1u ||
        engine->consumer_count != model->consumer_count) return 0;
    const hyrx_queue_t *queue = engine->queues[0];
    if (!queue || hyrx_queue_total(queue) != model->ready_count + model->unacked_count ||
        queue->unacked_count != model->unacked_count ||
        hyrx_queue_total(queue) > MODEL_CAPACITY) return 0;

    if (queue->unacked_head_tag != (model->unacked_count ? model->unacked[0].tag : 0) ||
        queue->unacked_tail_tag != (model->unacked_count ? model->unacked[model->unacked_count - 1].tag : 0)) return 0;
    for (uint32_t i = 0; i < model->unacked_count; i++) {
        const model_delivery_t *expected = &model->unacked[i];
        // The production queue now swap-removes physical slots for O(1)
        // settlement. The reference model tracks logical delivery order, so
        // resolve each expected tag through the queue's public tag index.
        int actual_index = hyrx_queue_find_unacked(queue, expected->tag);
        if (actual_index < 0) return 0;
        const hyrx_unacked_entry_t *actual = &queue->unacked[actual_index];
        uint64_t expected_prev = i ? model->unacked[i - 1].tag : 0;
        uint64_t expected_next = i + 1 < model->unacked_count ? model->unacked[i + 1].tag : 0;
        if (actual->delivery_tag != expected->tag ||
            actual->consumer_id != expected->consumer_id ||
            actual->order_prev_tag != expected_prev || actual->order_next_tag != expected_next ||
            !actual->msg || actual->msg->message_id != expected->message.id ||
            actual->msg->delivery_count != expected->message.deliveries) return 0;
        uint32_t owner = 0;
        while (owner < model->consumer_count &&
               model->consumers[owner].id != expected->consumer_id) owner++;
        if (owner == model->consumer_count) return 0;
    }

    for (uint32_t i = 0; i < model->consumer_count; i++) {
        const model_consumer_t *expected = &model->consumers[i];
        int actual_index = hyrx_engine_find_consumer(engine, expected->id);
        if (actual_index < 0) return 0;
        const hyrx_consumer_t *actual = &engine->consumers[actual_index];
        if (actual->prefetch != expected->prefetch ||
            actual->outstanding != expected->outstanding) return 0;
        uint32_t actual_outstanding = 0;
        for (uint32_t j = 0; j < model->unacked_count; j++) {
            if (model->unacked[j].consumer_id == expected->id) actual_outstanding++;
        }
        if (actual_outstanding != expected->outstanding ||
            expected->outstanding > expected->prefetch) return 0;
    }

    hyrx_engine_stats_t stats = hyrx_engine_stats(engine);
    return stats.messages_published == model->published &&
        stats.messages_delivered == model->delivered &&
        stats.messages_acknowledged == model->acknowledged &&
        stats.messages_rejected == model->rejected &&
        stats.active_queues == 1u &&
        stats.active_consumers == model->consumer_count;
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    if (!data || size == 0) return 0;
    hyrx_engine_t *engine = hyrx_engine_create_with_capacity(MODEL_CAPACITY);
    if (!engine) return 0;
    if (!hyrx_engine_declare_queue(engine, "model-q")) {
        hyrx_engine_destroy(engine);
        return 0;
    }

    reference_model_t model = {0};
    model.next_message_id = 1;
    model.next_delivery_tag = 1;
    size_t operations = size / 4u;
    if (operations > MODEL_MAX_OPERATIONS) operations = MODEL_MAX_OPERATIONS;

    for (size_t op = 0; op < operations; op++) {
        const uint8_t *v = data + op * 4u;
        uint32_t consumer_index = model.consumer_count ? v[1] % model.consumer_count : 0u;

        switch (v[0] % 7u) {
            case 0: { /* Publish: compare capacity and exact payload/metadata identity. */
                if (model.ready_count + model.unacked_count < MODEL_CAPACITY) {
                    uint64_t id = model.next_message_id++;
                    uint8_t payload[8];
                    memcpy(payload, &id, sizeof(id));
                    hyrx_message_t *message = hyrx_message_create("model.event", payload, sizeof(payload));
                    if (!message) __builtin_trap();
                    message->message_id = id;
                    uint32_t routed = hyrx_engine_publish_to_queue(engine, message, "model-q");
                    hyrx_message_destroy(message);
                    if (routed != 1u || model.ready_count >= MODEL_CAPACITY) __builtin_trap();
                    model.ready[model.ready_count++] = (model_message_t){id, 0};
                    model.published++;
                } else {
                    uint8_t payload = v[3];
                    hyrx_message_t *message = hyrx_message_create("model.event", &payload, 1);
                    if (!message) __builtin_trap();
                    if (hyrx_engine_publish_to_queue(engine, message, "model-q") != 0u) __builtin_trap();
                    hyrx_message_destroy(message);
                }
                break;
            }
            case 1: { /* Add a consumer with a small, modelled prefetch window. */
                if (model.consumer_count < MODEL_MAX_CONSUMERS) {
                    uint64_t id = hyrx_engine_consume(engine, "model-q");
                    if (!id) __builtin_trap();
                    uint32_t prefetch = 1u + (v[3] % 4u);
                    int ci = hyrx_engine_find_consumer(engine, id);
                    if (ci < 0) __builtin_trap();
                    engine->consumers[ci].prefetch = prefetch;
                    model.consumers[model.consumer_count++] =
                        (model_consumer_t){id, prefetch, 0};
                } /* The model deliberately caps tracked consumers at four;
                     * do not confuse that oracle bound with the engine's 1,024 limit. */
                break;
            }
            case 2: { /* Deliver the exact head of the independent FIFO model. */
                if (model.consumer_count) {
                    model_consumer_t *consumer = &model.consumers[consumer_index];
                    uint64_t expected_tag = 0;
                    if (consumer->outstanding < consumer->prefetch && model.ready_count) {
                        expected_tag = model.next_delivery_tag++;
                    }
                    uint64_t actual_tag = hyrx_engine_next_message(engine, consumer->id);
                    if (actual_tag != expected_tag) __builtin_trap();
                    if (expected_tag) {
                        model_message_t message = model.ready[0];
                        remove_ready(&model, 0);
                        message.deliveries++;
                        const hyrx_message_t *actual_message =
                            hyrx_engine_get_delivery(engine, consumer->id, expected_tag);
                        uint32_t actual_length = 0;
                        const uint8_t *actual_payload = hyrx_engine_read_payload(
                            engine, consumer->id, expected_tag, &actual_length);
                        uint64_t actual_id = 0;
                        if (!actual_message || !actual_payload || actual_length != sizeof(actual_id)) __builtin_trap();
                        memcpy(&actual_id, actual_payload, sizeof(actual_id));
                        if (actual_id != message.id ||
                            actual_message->message_id != message.id ||
                            actual_message->delivery_count != message.deliveries) __builtin_trap();
                        model.unacked[model.unacked_count++] =
                            (model_delivery_t){expected_tag, consumer->id, message};
                        consumer->outstanding++;
                        model.delivered++;
                    }
                } else if (hyrx_engine_next_message(engine, UINT64_MAX) != 0u) {
                    __builtin_trap();
                }
                break;
            }
            case 3: { /* ACK or reject, including deliberate cross-consumer attempts. */
                if (model.unacked_count) {
                    uint32_t di = v[2] % model.unacked_count;
                    model_delivery_t delivery = model.unacked[di];
                    uint64_t caller = (v[3] & 1u) ? delivery.consumer_id : UINT64_MAX;
                    int expected = caller == delivery.consumer_id;
                    int acknowledge = (v[3] & 2u) != 0;
                    int actual = acknowledge
                        ? hyrx_engine_acknowledge(engine, caller, delivery.tag)
                        : hyrx_engine_reject(engine, caller, delivery.tag);
                    if (actual != expected) __builtin_trap();
                    if (expected) {
                        int ci = hyrx_engine_find_consumer(engine, caller);
                        if (ci < 0 || model.consumers[ci].outstanding == 0) __builtin_trap();
                        model.consumers[ci].outstanding--;
                        remove_unacked(&model, di);
                        if (acknowledge) model.acknowledged++;
                        else {
                            if (model.ready_count >= MODEL_CAPACITY) __builtin_trap();
                            model.ready[model.ready_count++] = delivery.message;
                            model.rejected++;
                        }
                    }
                } else {
                    if (hyrx_engine_acknowledge(engine, UINT64_MAX, UINT64_MAX) != 0 ||
                        hyrx_engine_reject(engine, UINT64_MAX, UINT64_MAX) != 0) __builtin_trap();
                }
                break;
            }
            case 4: { /* Cancel one consumer; append its deliveries to the ready FIFO. */
                if (model.consumer_count) {
                    uint64_t id = model.consumers[consumer_index].id;
                    model_message_t requeue[MODEL_CAPACITY];
                    uint32_t requeue_count = 0;
                    uint32_t i = 0;
                    while (i < model.unacked_count) {
                        if (model.unacked[i].consumer_id == id) {
                            requeue[requeue_count++] = model.unacked[i].message;
                            remove_unacked(&model, i);
                        } else i++;
                    }
                    if (!hyrx_engine_unregister_consumer(engine, id)) __builtin_trap();
                    if (model.ready_count + requeue_count > MODEL_CAPACITY) __builtin_trap();
                    for (uint32_t j = 0; j < requeue_count; j++) {
                        model.ready[model.ready_count++] = requeue[j];
                    }
                    remove_consumer(&model, consumer_index);
                }
                break;
            }
            case 5: { /* Verify payload and metadata access for owner and non-owner. */
                if (model.unacked_count) {
                    const model_delivery_t *delivery = &model.unacked[v[2] % model.unacked_count];
                    uint64_t caller = (v[3] & 1u) ? delivery->consumer_id : UINT64_MAX;
                    uint32_t length = UINT32_MAX;
                    const uint8_t *payload = hyrx_engine_read_payload(
                        engine, caller, delivery->tag, &length);
                    const hyrx_message_t *envelope =
                        hyrx_engine_get_delivery(engine, caller, delivery->tag);
                    if (caller == delivery->consumer_id) {
                        uint64_t id = 0;
                        if (!payload || length != sizeof(id) || !envelope) __builtin_trap();
                        memcpy(&id, payload, sizeof(id));
                        if (id != delivery->message.id ||
                            envelope->message_id != delivery->message.id ||
                            envelope->delivery_count != delivery->message.deliveries) __builtin_trap();
                    } else if (payload || length != 0u || envelope) __builtin_trap();
                }
                break;
            }
            case 6: /* Invalid identifiers and stale delivery tags must fail closed. */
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
