#include "engine.h"
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#define FUZZ_QUEUE_COUNT 3u
#define FUZZ_MAX_OPERATIONS 256u
#define FUZZ_QUEUE_CAPACITY 32u

static const char *queue_names[FUZZ_QUEUE_COUNT] = {"fuzz-q0", "fuzz-q1", "fuzz-q2"};

static int check_invariants(const hyrx_engine_t *engine) {
    if (!engine || engine->queue_count != FUZZ_QUEUE_COUNT) return 0;
    if (engine->consumer_count > HYRX_ENGINE_MAX_CONSUMERS) return 0;

    for (uint32_t qi = 0; qi < engine->queue_count; qi++) {
        const hyrx_queue_t *queue = engine->queues[qi];
        if (!queue || queue->inbox_count > queue->capacity ||
            queue->outbox_count > queue->capacity ||
            queue->unacked_count > queue->capacity ||
            hyrx_queue_total(queue) > queue->capacity) return 0;
        for (uint32_t ui = 0; ui < queue->unacked_count; ui++) {
            const hyrx_unacked_entry_t *entry = &queue->unacked[ui];
            if (!entry->msg || entry->delivery_tag == 0 || entry->consumer_id == 0) return 0;
            int owner = hyrx_engine_find_consumer(engine, entry->consumer_id);
            if (owner < 0 || strcmp(engine->consumers[owner].queue_name, queue->name) != 0) return 0;
            if (entry->msg->header_count > HYRX_MAX_HEADERS ||
                hyrx_message_payload_size(entry->msg) > HYRX_MAX_PAYLOAD_BYTES) return 0;
        }
    }

    for (uint32_t ci = 0; ci < engine->consumer_count; ci++) {
        const hyrx_consumer_t *consumer = &engine->consumers[ci];
        int qi = hyrx_engine_find_queue(engine, consumer->queue_name);
        if (qi < 0 || consumer->id == 0 || consumer->prefetch == 0) return 0;
        uint32_t actual = 0;
        const hyrx_queue_t *queue = engine->queues[qi];
        for (uint32_t ui = 0; ui < queue->unacked_count; ui++) {
            if (queue->unacked[ui].consumer_id == consumer->id) actual++;
        }
        if (actual != consumer->outstanding || actual > consumer->prefetch) return 0;
    }
    return 1;
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    if (!data || size == 0) return 0;

    hyrx_engine_t *engine = hyrx_engine_create_with_capacity(FUZZ_QUEUE_CAPACITY);
    if (!engine) return 0;

    for (uint32_t qi = 0; qi < FUZZ_QUEUE_COUNT; qi++) {
        if (!hyrx_engine_declare_queue(engine, queue_names[qi])) goto done;
    }
    if (!hyrx_engine_declare_exchange(engine, "fuzz.direct", HYRX_EXCHANGE_DIRECT) ||
        !hyrx_engine_declare_exchange(engine, "fuzz.topic", HYRX_EXCHANGE_TOPIC) ||
        !hyrx_engine_declare_exchange(engine, "fuzz.fanout", HYRX_EXCHANGE_FANOUT)) goto done;

    for (uint32_t qi = 0; qi < FUZZ_QUEUE_COUNT; qi++) {
        if (!hyrx_engine_bind_queue(engine, queue_names[qi], "fuzz.direct", "event") ||
            !hyrx_engine_bind_queue(engine, queue_names[qi], "fuzz.topic", "event.#") ||
            !hyrx_engine_bind_queue(engine, queue_names[qi], "fuzz.fanout", "")) goto done;
    }
    if (!check_invariants(engine)) __builtin_trap();

    size_t operations = size / 4u;
    if (operations > FUZZ_MAX_OPERATIONS) operations = FUZZ_MAX_OPERATIONS;
    for (size_t op = 0; op < operations; op++) {
        const uint8_t *v = data + op * 4u;
        uint32_t qi = v[1] % FUZZ_QUEUE_COUNT;
        uint64_t consumer_id = 0;
        if (engine->consumer_count) {
            consumer_id = engine->consumers[v[2] % engine->consumer_count].id;
        }

        switch (v[0] % 13u) {
            case 0: { /* Publish with caller metadata and binary payload. */
                uint8_t payload[3] = {v[1], v[2], v[3]};
                hyrx_message_t *message = hyrx_message_create(
                    (v[1] & 1u) ? "event.created" : "event", payload, sizeof(payload));
                if (message) {
                    message->message_id = ((uint64_t)v[1] << 32) | ((uint64_t)v[2] << 8) | v[3];
                    char header_value[4] = {(char)('a' + v[1] % 26u),
                                            (char)('a' + v[2] % 26u),
                                            (char)('a' + v[3] % 26u), 0};
                    (void)hyrx_message_set_header(message, "fuzz", header_value);
                    (void)hyrx_engine_publish_to_queue(engine, message, queue_names[qi]);
                    hyrx_message_destroy(message);
                }
                break;
            }
            case 1: { /* Exercise direct, topic and fanout atomic routing. */
                uint8_t payload[2] = {v[2], v[3]};
                hyrx_message_t *message = hyrx_message_create("event.created", payload, sizeof(payload));
                if (message) {
                    const char *exchange = (v[1] % 3u == 0) ? "fuzz.direct" :
                                           (v[1] % 3u == 1) ? "fuzz.topic" : "fuzz.fanout";
                    (void)hyrx_engine_publish(engine, message, exchange);
                    hyrx_message_destroy(message);
                }
                break;
            }
            case 2: /* Create consumers until capacity or duplicate conditions reject. */
                (void)hyrx_engine_consume(engine, queue_names[qi]);
                break;
            case 3: /* Deliver subject to the consumer's prefetch. */
                if (consumer_id) (void)hyrx_engine_next_message(engine, consumer_id);
                break;
            case 4: /* Acknowledge a selected owned or foreign tag. */
            case 5: { /* Reject/requeue a selected owned or foreign tag. */
                uint64_t tag = (uint64_t)v[3] + 1u;
                if (engine->queue_count) {
                    const hyrx_queue_t *queue = engine->queues[qi];
                    if (queue->unacked_count) {
                        tag = queue->unacked[v[2] % queue->unacked_count].delivery_tag;
                        if ((v[3] & 1u) && engine->consumer_count) {
                            consumer_id = engine->consumers[v[3] % engine->consumer_count].id;
                        }
                    }
                }
                if (consumer_id) {
                    if ((v[0] % 12u) == 4u) (void)hyrx_engine_acknowledge(engine, consumer_id, tag);
                    else (void)hyrx_engine_reject(engine, consumer_id, tag);
                }
                break;
            }
            case 6: /* Cancel consumer and requeue its outstanding messages. */
                if (consumer_id) (void)hyrx_engine_unregister_consumer(engine, consumer_id);
                break;
            case 7: /* Probe ownership-protected payload and metadata access. */
                if (consumer_id) {
                    uint64_t tag = (uint64_t)v[3] + 1u;
                    uint32_t length = UINT32_MAX;
                    (void)hyrx_engine_read_payload(engine, consumer_id, tag, &length);
                    (void)hyrx_engine_get_delivery(engine, consumer_id, tag);
                }
                break;
            case 8: /* Invalid consumer identifiers must be harmless. */
                (void)hyrx_engine_next_message(engine, UINT64_MAX);
                (void)hyrx_engine_acknowledge(engine, UINT64_MAX, UINT64_MAX);
                (void)hyrx_engine_reject(engine, UINT64_MAX, UINT64_MAX);
                break;
            case 9: /* Repeated header writes exercise metadata bounds. */
                if (consumer_id) {
                    (void)hyrx_engine_next_message(engine, consumer_id);
                    int ci = hyrx_engine_find_consumer(engine, consumer_id);
                    if (ci >= 0) {
                        int qindex = hyrx_engine_find_queue(engine, engine->consumers[ci].queue_name);
                        if (qindex >= 0 && engine->queues[qindex]->unacked_count) {
                            hyrx_message_t *message = engine->queues[qindex]->unacked[
                                engine->queues[qindex]->unacked_count - 1u].msg;
                            (void)hyrx_message_set_header(message, "fuzz-extra", "metadata");
                        }
                    }
                }
                break;
            case 10: /* Duplicate declarations/bindings must fail without mutation. */
                (void)hyrx_engine_declare_queue(engine, queue_names[qi]);
                (void)hyrx_engine_declare_exchange(engine, "fuzz.topic", HYRX_EXCHANGE_TOPIC);
                (void)hyrx_engine_bind_queue(engine, queue_names[qi], "fuzz.topic", "event.#");
                break;
            case 11: { /* Delete/recreate a queue; cancellation and bindings must be cleaned up. */
                if (hyrx_engine_delete_queue(engine, queue_names[qi]) >= 0) {
                    if (!hyrx_engine_declare_queue(engine, queue_names[qi])) __builtin_trap();
                    if (!hyrx_engine_bind_queue(engine, queue_names[qi], "fuzz.direct", "event") ||
                        !hyrx_engine_bind_queue(engine, queue_names[qi], "fuzz.fanout", "")) __builtin_trap();
                    if (hyrx_engine_has_exchange(engine, "fuzz.topic") &&
                        !hyrx_engine_bind_queue(engine, queue_names[qi], "fuzz.topic", "event.#")) __builtin_trap();
                }
                break;
            }
            case 12: { /* Delete/recreate exchange and prove stale bindings do not survive. */
                (void)hyrx_engine_delete_exchange(engine, "fuzz.topic");
                if (!hyrx_engine_declare_exchange(engine, "fuzz.topic", HYRX_EXCHANGE_TOPIC)) __builtin_trap();
                for (uint32_t index = 0; index < FUZZ_QUEUE_COUNT; index++) {
                    if (!hyrx_engine_bind_queue(engine, queue_names[index], "fuzz.topic", "event.#")) __builtin_trap();
                }
                break;
            }
        }

        if (!check_invariants(engine)) __builtin_trap();
        hyrx_engine_stats_t stats = hyrx_engine_stats(engine);
        if (stats.active_queues != FUZZ_QUEUE_COUNT ||
            stats.active_consumers != engine->consumer_count ||
            stats.messages_acknowledged > stats.messages_delivered ||
            stats.messages_rejected > stats.messages_delivered) __builtin_trap();
    }

done:
    hyrx_engine_destroy(engine);
    return 0;
}
