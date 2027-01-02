/// Hyrx WASM — Native test suite for the C implementation.
///
/// Compile: gcc -Isrc -o hyrx_test src/test_hyrx.c && ./hyrx_test

#include "engine.h"
#include "hyrx_wasm.h"
#include <stdio.h>
#include <assert.h>
#include <string.h>

#ifdef HYRX_TEST_ALLOCATOR
// Shared with hyrx_wasm.c so raw ABI allocations participate in failure injection.
long _hyrx_test_allocations_before_failure = -1;
#endif

static int tests_passed = 0;
static int tests_failed = 0;

#define TEST(name) printf("  %-40s ", name);
#define PASS() do { printf("OK\n"); tests_passed++; } while(0)
#define FAIL(msg) do { printf("FAIL: %s\n", msg); tests_failed++; } while(0)

#define ASSERT(expr) do { \
    if (!(expr)) { FAIL(#expr); return; } \
} while(0)

static void test_buffer(void) {
    TEST("buffer: create/read/append/clear");
    hyrx_buffer_t *empty = hyrx_buffer_create(0);
    ASSERT(empty != NULL);
    ASSERT(hyrx_buffer_capacity(empty) == 0);
    hyrx_buffer_destroy(empty);

    hyrx_buffer_t *buf = hyrx_buffer_create(64);
    ASSERT(buf != NULL);
    ASSERT(hyrx_buffer_size(buf) == 0);
    ASSERT(hyrx_buffer_capacity(buf) == 64);

    hyrx_buffer_append(buf, 0x41);
    hyrx_buffer_append(buf, 0x42);
    hyrx_buffer_append(buf, 0x43);
    ASSERT(hyrx_buffer_size(buf) == 3);
    ASSERT(hyrx_buffer_get(buf, 0) == 0x41);
    ASSERT(hyrx_buffer_get(buf, 1) == 0x42);
    ASSERT(hyrx_buffer_get(buf, 2) == 0x43);

    hyrx_buffer_clear(buf);
    ASSERT(hyrx_buffer_size(buf) == 0);

    uint32_t len;
    uint8_t *bytes = hyrx_buffer_to_bytes(buf, &len);
    ASSERT(len == 0);
    free(bytes);

    hyrx_buffer_destroy(buf);
    PASS();
}

static void test_pool(void) {
    TEST("pool: acquire/release/reuse");
    hyrx_pool_t *pool = hyrx_pool_create(1024, 8);
    ASSERT(pool != NULL);

    hyrx_buffer_t *b1 = hyrx_pool_acquire(pool, 128);
    ASSERT(b1 != NULL);
    ASSERT(hyrx_buffer_capacity(b1) >= 128);

    hyrx_pool_stats_t s = hyrx_pool_stats(pool);
    ASSERT(s.allocations == 1);
    ASSERT(s.in_use == 1);

    hyrx_pool_release(pool, b1);
    s = hyrx_pool_stats(pool);
    ASSERT(s.in_use == 0);
    ASSERT(s.reuses == 0); // first acquire was alloc, not reuse

    hyrx_buffer_t *b2 = hyrx_pool_acquire(pool, 128);
    ASSERT(b2 != NULL);
    s = hyrx_pool_stats(pool);
    ASSERT(s.reuses == 1); // b2 came from free list

    hyrx_pool_release(pool, b2);

    // A pool must drop its own reference, not recycle a buffer which remains
    // visible to another message owner.
    hyrx_buffer_t *shared = hyrx_pool_acquire(pool, 128);
    ASSERT(shared != NULL);
    ASSERT(hyrx_buffer_retain(shared));
    ASSERT(shared->ref_count == 2);
    hyrx_pool_release(pool, shared);
    ASSERT(shared->ref_count == 1);
    ASSERT(hyrx_pool_stats(pool).in_use == 0);
    hyrx_buffer_t *fresh = hyrx_pool_acquire(pool, 128);
    ASSERT(fresh != NULL && fresh != shared);
    hyrx_pool_release(pool, fresh);
    hyrx_buffer_destroy(shared);
    hyrx_pool_destroy(pool);
    PASS();
}

static void test_message(void) {
    TEST("message: create/payload/headers");
    uint8_t data[] = {0xDE, 0xAD, 0xBE, 0xEF};
    hyrx_message_t *msg = hyrx_message_create("test.key", data, 4);
    ASSERT(msg != NULL);
    ASSERT(strcmp(hyrx_message_routing_key(msg), "test.key") == 0);

    uint32_t len;
    const uint8_t *payload = hyrx_message_payload(msg, &len);
    ASSERT(len == 4);
    ASSERT(payload[0] == 0xDE);
    ASSERT(payload[3] == 0xEF);

    hyrx_message_set_header(msg, "content-type", "application/json");
    ASSERT(strcmp(hyrx_message_get_header(msg, "content-type"), "application/json") == 0);
    ASSERT(hyrx_message_get_header(msg, "missing") == NULL);

    const uint8_t property_bytes[] = {0x00, 0x3c, 0x00, 0x00, 0x01, 0x02};
    ASSERT(hyrx_message_set_content_properties(msg, property_bytes, sizeof(property_bytes)) == 0);
    ASSERT(hyrx_message_content_properties_size(msg) == sizeof(property_bytes));
    hyrx_message_t *clone = hyrx_message_clone(msg);
    ASSERT(clone != NULL);
    ASSERT(clone->payload == msg->payload);
    ASSERT(msg->payload->ref_count == 2);
    ASSERT(clone->content_properties == msg->content_properties);
    ASSERT(msg->content_properties->ref_count == 2);
    uint32_t property_len = 0;
    const uint8_t *cloned_properties = hyrx_message_content_properties(clone, &property_len);
    ASSERT(property_len == sizeof(property_bytes));
    ASSERT(memcmp(cloned_properties, property_bytes, sizeof(property_bytes)) == 0);
    ASSERT(hyrx_message_set_content_properties(msg, NULL, 0) == 0);
    ASSERT(hyrx_message_content_properties_size(msg) == 0);
    ASSERT(hyrx_message_content_properties_size(clone) == sizeof(property_bytes));
    ASSERT(clone->content_properties->ref_count == 1);
    hyrx_message_destroy(clone);
    ASSERT(msg->payload->ref_count == 1);

    hyrx_message_destroy(msg);

    // A clone retains the immutable payload after the original envelope dies.
    hyrx_message_t *owner = hyrx_message_create("shared-owner", data, sizeof(data));
    ASSERT(owner != NULL);
    hyrx_message_t *survivor = hyrx_message_clone(owner);
    ASSERT(survivor != NULL);
    hyrx_message_destroy(owner);
    payload = hyrx_message_payload(survivor, &len);
    ASSERT(len == sizeof(data));
    ASSERT(memcmp(payload, data, sizeof(data)) == 0);
    ASSERT(survivor->payload->ref_count == 1);
    hyrx_message_destroy(survivor);

    hyrx_message_t *empty = hyrx_message_create("empty", NULL, 0);
    ASSERT(empty != NULL);
    payload = hyrx_message_payload(empty, &len);
    ASSERT(payload != NULL && len == 0);
    hyrx_message_destroy(empty);
    PASS();
}

static void test_queue(void) {
    TEST("queue: enqueue/dequeue/ack/reject");
    hyrx_queue_t *q = hyrx_queue_create("test-q", 10);
    ASSERT(q != NULL);
    ASSERT(hyrx_queue_depth(q) == 0);

    hyrx_message_t *m1 = hyrx_message_create("key1", (uint8_t*)"aaa", 3);
    hyrx_message_t *m2 = hyrx_message_create("key2", (uint8_t*)"bbb", 3);
    ASSERT(hyrx_queue_enqueue(q, m1));
    ASSERT(hyrx_queue_enqueue(q, m2));
    ASSERT(hyrx_queue_depth(q) == 2);

    uint64_t tag1 = hyrx_queue_dequeue(q);
    ASSERT(tag1 == 1); // zero is reserved for no delivery
    ASSERT(hyrx_queue_depth(q) == 1);

    uint32_t len;
    const uint8_t *payload = hyrx_queue_read_payload(q, tag1, &len);
    ASSERT(len == 3);
    ASSERT(payload[0] == 'a');

    // Purge removes the remaining ready message but leaves tag1 in flight.
    ASSERT(hyrx_queue_purge(q) == 1);
    ASSERT(hyrx_queue_depth(q) == 0);
    payload = hyrx_queue_read_payload(q, tag1, &len);
    ASSERT(payload != NULL && len == 3 && memcmp(payload, "aaa", 3) == 0);
    ASSERT(hyrx_queue_acknowledge(q, tag1));

    // Rejected deliveries return to the ready store and are purgeable.
    hyrx_message_t *m3 = hyrx_message_create("key3", (uint8_t *)"ccc", 3);
    ASSERT(m3 != NULL && hyrx_queue_enqueue(q, m3));
    uint64_t tag2 = hyrx_queue_dequeue(q);
    ASSERT(tag2 == 2);
    ASSERT(hyrx_queue_reject(q, tag2));
    ASSERT(hyrx_queue_depth(q) == 1);
    ASSERT(hyrx_queue_purge(q) == 1);
    ASSERT(hyrx_queue_depth(q) == 0);

    // Discard destroys an in-flight delivery without returning it to ready state.
    hyrx_message_t *m4 = hyrx_message_create("key4", (uint8_t *)"ddd", 3);
    ASSERT(m4 != NULL && hyrx_queue_enqueue(q, m4));
    uint64_t tag3 = hyrx_queue_dequeue(q);
    ASSERT(tag3 != 0);
    ASSERT(hyrx_queue_discard_for_consumer(q, tag3, 0) == 1);
    ASSERT(hyrx_queue_total(q) == 0);
    ASSERT(hyrx_queue_find_unacked(q, tag3) < 0);

    // Delivery-tag index: single settlement swap-removes one entry and
    // updates the moved entry's index without shifting the rest of the array.
    hyrx_queue_t *indexed = hyrx_queue_create("indexed-q", 16);
    ASSERT(indexed != NULL);
    for (uint32_t i = 0; i < 4; i++) {
        char body[2] = {(char)('a' + i), 0};
        ASSERT(hyrx_queue_enqueue(indexed, hyrx_message_create("idx", (const uint8_t *)body, 1)));
    }
    uint64_t idx_tag1 = hyrx_queue_dequeue_for_consumer(indexed, 11);
    uint64_t idx_tag2 = hyrx_queue_dequeue_for_consumer(indexed, 22);
    uint64_t idx_tag3 = hyrx_queue_dequeue_for_consumer(indexed, 11);
    uint64_t idx_tag4 = hyrx_queue_dequeue_for_consumer(indexed, 22);
    ASSERT(idx_tag1 == 1 && idx_tag2 == 2 && idx_tag3 == 3 && idx_tag4 == 4);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag1) == 0);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag2) == 1);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag3) == 2);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag4) == 3);
    ASSERT(hyrx_queue_acknowledge_for_consumer(indexed, idx_tag2, 22));
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag1) == 0);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag2) < 0);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag3) == 2);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag4) == 1);
    ASSERT(hyrx_queue_acknowledge_for_consumer(indexed, idx_tag1, 11));
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag3) == 0);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag4) == 1);
    ASSERT(hyrx_queue_requeue_consumer(indexed, 11) == 1);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag4) == 0);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag3) < 0);
    ASSERT(hyrx_queue_depth(indexed) == 1);
    // Requeue preserves delivery order and owner indexes for the other consumer.
    uint64_t redelivery = hyrx_queue_dequeue(indexed);
    ASSERT(redelivery == 5);
    ASSERT(hyrx_queue_find_unacked(indexed, idx_tag4) == 0);
    ASSERT(hyrx_queue_find_unacked(indexed, redelivery) == 1);
    ASSERT(hyrx_queue_acknowledge_for_consumer(indexed, idx_tag4, 22));
    ASSERT(hyrx_queue_acknowledge(indexed, redelivery));
    ASSERT(indexed->unacked_count == 0);
    hyrx_queue_destroy(indexed);

    // ACK swap-removal must not change logical delivery order used by bulk
    // consumer cancellation and redelivery.
    hyrx_queue_t *ordered = hyrx_queue_create("ordered-requeue", 8);
    ASSERT(ordered != NULL);
    const uint8_t ordered_payloads[4] = {'a', 'b', 'c', 'd'};
    for (uint32_t i = 0; i < 4; i++) {
        hyrx_message_t *ordered_message = hyrx_message_create("ordered", &ordered_payloads[i], 1);
        ASSERT(ordered_message != NULL && hyrx_queue_enqueue(ordered, ordered_message));
    }
    uint64_t ordered_tags[4];
    for (uint32_t i = 0; i < 4; i++) {
        ordered_tags[i] = hyrx_queue_dequeue_for_consumer(ordered, 77);
        ASSERT(ordered_tags[i] == i + 1);
    }
    ASSERT(hyrx_queue_acknowledge_for_consumer(ordered, ordered_tags[1], 77));
    ASSERT(hyrx_queue_requeue_consumer(ordered, 77) == 3);
    const uint8_t expected_order[3] = {'a', 'c', 'd'};
    for (uint32_t i = 0; i < 3; i++) {
        uint64_t redelivered_tag = hyrx_queue_dequeue_for_consumer(ordered, 77);
        ASSERT(redelivered_tag != 0);
        uint32_t payload_len = 0;
        const uint8_t *payload = hyrx_queue_read_payload_for_consumer(ordered, redelivered_tag, 77, &payload_len);
        ASSERT(payload != NULL && payload_len == 1 && payload[0] == expected_order[i]);
        ASSERT(hyrx_queue_acknowledge_for_consumer(ordered, redelivered_tag, 77));
    }
    ASSERT(ordered->unacked_count == 0);
    hyrx_queue_destroy(ordered);

    hyrx_queue_destroy(q);

    // Exhaustion must not wrap the valid delivery-tag range through zero.
    hyrx_queue_t *wrap = hyrx_queue_create("tag-wrap", 4);
    ASSERT(wrap != NULL);
    ASSERT(hyrx_queue_enqueue(wrap, hyrx_message_create("a", (const uint8_t *)"a", 1)));
    ASSERT(hyrx_queue_enqueue(wrap, hyrx_message_create("b", (const uint8_t *)"b", 1)));
    wrap->next_delivery_tag = UINT64_MAX;
    ASSERT(hyrx_queue_dequeue(wrap) == UINT64_MAX);
    ASSERT(hyrx_queue_dequeue(wrap) == 0);
    ASSERT(hyrx_queue_depth(wrap) == 1); // message remains queued after exhaustion
    hyrx_queue_destroy(wrap);
    PASS();
}

static void test_engine_batch_publish(void) {
    TEST("engine: atomic multi-queue publish and allocation rollback");
    hyrx_engine_t *e = hyrx_engine_create_with_capacity(1);
    ASSERT(e != NULL);
    ASSERT(hyrx_engine_declare_queue(e, "batch-a"));
    ASSERT(hyrx_engine_declare_queue(e, "batch-b"));
    const uint8_t payload[] = {0x11, 0x22, 0x33};
    hyrx_message_t *msg = hyrx_message_create("headers.route", payload, sizeof(payload));
    ASSERT(msg != NULL);
    msg->message_id = 0x123456789abcdef0ULL;
    const uint8_t props[] = {0x00, 0x3c, 0x00, 0x00, 0x00, 0x00};
    ASSERT(hyrx_message_set_content_properties(msg, props, sizeof(props)) == 0);
    const char *destinations[] = {"batch-a", "batch-b"};

    // A full second destination must not leave a partial first-queue publish.
    hyrx_message_t *filler = hyrx_message_create("filler", payload, sizeof(payload));
    ASSERT(filler != NULL);
    ASSERT(hyrx_engine_publish_to_queue(e, filler, "batch-b") == 1);
    hyrx_message_destroy(filler);
    uint64_t published_before = e->messages_published;
    ASSERT(hyrx_engine_publish_to_queues(e, msg, destinations, 2) == 0);
    ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "batch-a")]) == 0);
    ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "batch-b")]) == 1);
    ASSERT(e->messages_published == published_before);
    ASSERT(hyrx_engine_purge_queue(e, "batch-b") == 1);

    // Each of the two destination clones allocates one envelope; payload and
    // properties are retained by reference. Fail both allocation boundaries.
    published_before = e->messages_published;
    for (long fail_after = 0; fail_after < 2; fail_after++) {
        hyrx_test_allocator_fail_after(fail_after);
        uint32_t result = hyrx_engine_publish_to_queues(e, msg, destinations, 2);
        hyrx_test_allocator_reset();
        ASSERT(result == 0);
        ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "batch-a")]) == 0);
        ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "batch-b")]) == 0);
        ASSERT(e->messages_published == published_before);
    }
    ASSERT(hyrx_engine_publish_to_queues(e, msg, destinations, 2) == 2);
    ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "batch-a")]) == 1);
    ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "batch-b")]) == 1);
    hyrx_message_destroy(msg);
    hyrx_engine_destroy(e);
    hyrx_test_allocator_reset();
    PASS();
}

static void test_engine_indexes(void) {
    TEST("engine: bounded name and consumer hash indexes survive deletion/reuse");
    hyrx_engine_t *e = hyrx_engine_create();
    ASSERT(e != NULL);
    char queues[20][32];
    char exchanges[20][32];
    uint64_t consumers[20] = {0};

    for (uint32_t i = 0; i < 20; i++) {
        snprintf(queues[i], sizeof(queues[i]), "index-queue-%02u", i);
        snprintf(exchanges[i], sizeof(exchanges[i]), "index-exchange-%02u", i);
        ASSERT(hyrx_engine_declare_queue(e, queues[i]));
        ASSERT(hyrx_engine_declare_exchange(e, exchanges[i], HYRX_EXCHANGE_DIRECT));
        consumers[i] = hyrx_engine_consume(e, queues[i]);
        ASSERT(consumers[i] != 0);
        ASSERT(hyrx_engine_find_queue(e, queues[i]) == (int)i);
        ASSERT(hyrx_engine_find_exchange(e, exchanges[i]) == (int)(i + 4));
        ASSERT(hyrx_engine_find_consumer(e, consumers[i]) == (int)i);
    }

    // Deleting a middle queue removes its consumers and repairs every shifted index.
    ASSERT(hyrx_engine_delete_queue(e, queues[7]) == 0);
    ASSERT(hyrx_engine_find_queue(e, queues[7]) < 0);
    ASSERT(hyrx_engine_find_consumer(e, consumers[7]) < 0);
    for (uint32_t i = 8; i < 20; i++) {
        ASSERT(hyrx_engine_find_queue(e, queues[i]) == (int)(i - 1));
        ASSERT(hyrx_engine_find_consumer(e, consumers[i]) == (int)(i - 1));
    }

    // Explicit consumer removal repairs the consumer map after stable compaction.
    ASSERT(hyrx_engine_unregister_consumer(e, consumers[2]));
    ASSERT(hyrx_engine_find_consumer(e, consumers[2]) < 0);
    for (uint32_t i = 3; i < 20; i++) {
        if (i == 7) continue;
        uint32_t expected = i - 1 - (i > 7 ? 1 : 0);
        ASSERT(hyrx_engine_find_consumer(e, consumers[i]) == (int)expected);
    }

    // Exchange deletion and same-name reuse must not leave stale hash entries.
    ASSERT(hyrx_engine_delete_exchange(e, exchanges[6]) == 0);
    ASSERT(hyrx_engine_find_exchange(e, exchanges[6]) < 0);
    for (uint32_t i = 7; i < 20; i++) {
        ASSERT(hyrx_engine_find_exchange(e, exchanges[i]) == (int)(i + 3));
    }
    ASSERT(hyrx_engine_declare_queue(e, queues[7]));
    ASSERT(hyrx_engine_find_queue(e, queues[7]) == 19);
    ASSERT(hyrx_engine_declare_exchange(e, exchanges[6], HYRX_EXCHANGE_DIRECT));
    ASSERT(hyrx_engine_find_exchange(e, exchanges[6]) == 23);

    hyrx_engine_destroy(e);
    PASS();
}

static void test_engine_discard(void) {
    TEST("engine: discard settlement removes delivery without requeue");
    hyrx_engine_t *e = hyrx_engine_create_with_capacity(4);
    ASSERT(e != NULL);
    ASSERT(hyrx_engine_declare_queue(e, "discard-q"));
    const uint8_t payload[] = {'d'};
    hyrx_message_t *msg = hyrx_message_create("discard", payload, sizeof(payload));
    ASSERT(msg != NULL);
    ASSERT(hyrx_engine_publish_to_queue(e, msg, "discard-q") == 1);
    hyrx_message_destroy(msg);
    uint64_t consumer = hyrx_engine_consume(e, "discard-q");
    ASSERT(consumer != 0);
    uint64_t tag = hyrx_engine_next_message(e, consumer);
    ASSERT(tag != 0);
    ASSERT(hyrx_engine_discard(e, consumer, tag) == 1);
    int q_idx = hyrx_engine_find_queue(e, "discard-q");
    ASSERT(q_idx >= 0);
    ASSERT(hyrx_queue_total(e->queues[q_idx]) == 0);
    ASSERT(e->messages_rejected == 1);
    ASSERT(e->consumers[hyrx_engine_find_consumer(e, consumer)].outstanding == 0);
    ASSERT(hyrx_engine_discard(e, consumer, tag) == 0);
    hyrx_engine_destroy(e);
    PASS();
}

static void test_engine_consumer_lifecycle(void) {
    TEST("engine: prefetch/ownership/cancel requeue");
    hyrx_engine_t *e = hyrx_engine_create();
    ASSERT(e != NULL);
    ASSERT(hyrx_engine_declare_queue(e, "lifecycle"));
    ASSERT(hyrx_engine_declare_queue(e, "purge-test"));
    hyrx_message_t *purge_one = hyrx_message_create("k", (const uint8_t *)"one", 3);
    hyrx_message_t *purge_two = hyrx_message_create("k", (const uint8_t *)"two", 3);
    ASSERT(purge_one != NULL && purge_two != NULL);
    ASSERT(hyrx_engine_publish_to_queue(e, purge_one, "purge-test") == 1);
    ASSERT(hyrx_engine_publish_to_queue(e, purge_two, "purge-test") == 1);
    hyrx_message_destroy(purge_one);
    hyrx_message_destroy(purge_two);
    ASSERT(hyrx_engine_purge_queue(e, "purge-test") == 2);
    int purge_queue_index = hyrx_engine_find_queue(e, "purge-test");
    ASSERT(purge_queue_index >= 0);
    ASSERT(hyrx_queue_depth(e->queues[purge_queue_index]) == 0);
    ASSERT(hyrx_engine_purge_queue(e, "missing-purge-queue") == 0xffffffffu);

    uint64_t first = hyrx_engine_consume(e, "lifecycle");
    ASSERT(first != 0);
    e->consumers[0].prefetch = 1;

    hyrx_message_t *m1 = hyrx_message_create("key", (const uint8_t *)"one", 3);
    hyrx_message_t *m2 = hyrx_message_create("key", (const uint8_t *)"two", 3);
    ASSERT(m1 != NULL && m2 != NULL);
    ASSERT(hyrx_engine_publish_to_queue(e, m1, "lifecycle") == 1);
    ASSERT(hyrx_engine_publish_to_queue(e, m2, "lifecycle") == 1);
    hyrx_message_destroy(m1);
    hyrx_message_destroy(m2);

    uint64_t tag1 = hyrx_engine_next_message(e, first);
    ASSERT(tag1 == 1);
    ASSERT(hyrx_engine_next_message(e, first) == 0); // prefetch is enforced

    uint64_t second = hyrx_engine_consume(e, "lifecycle");
    ASSERT(second != 0 && second != first);
    uint64_t tag2 = hyrx_engine_next_message(e, second);
    ASSERT(tag2 == 2);
    uint32_t foreign_len = 99;
    ASSERT(hyrx_engine_read_payload(e, second, tag1, &foreign_len) == NULL);
    ASSERT(foreign_len == 0); // cannot read another consumer's delivery
    ASSERT(hyrx_engine_read_payload(e, first, tag2, &foreign_len) == NULL);
    ASSERT(foreign_len == 0);
    ASSERT(!hyrx_engine_acknowledge(e, second, tag1)); // cannot ack another consumer's delivery
    ASSERT(!hyrx_engine_acknowledge(e, first, tag2));

    ASSERT(hyrx_engine_unregister_consumer(e, first));
    ASSERT(!hyrx_engine_acknowledge(e, first, tag1));

    // Cancelling the first consumer requeues its message for the remaining consumer.
    uint64_t tag3 = hyrx_engine_next_message(e, second);
    ASSERT(tag3 == 3);
    uint32_t len = 0;
    const uint8_t *payload = hyrx_engine_read_payload(e, second, tag3, &len);
    ASSERT(payload != NULL && len == 3);
    ASSERT(memcmp(payload, "one", 3) == 0);
    ASSERT(hyrx_engine_acknowledge(e, second, tag2));
    ASSERT(hyrx_engine_acknowledge(e, second, tag3));

    ASSERT(!hyrx_engine_unregister_consumer(e, first));

    // Cancelling a consumer with several deliveries preserves their relative FIFO order.
    ASSERT(hyrx_engine_declare_queue(e, "cancel-order"));
    const uint8_t order_payloads[3] = {'A', 'B', 'C'};
    for (uint32_t i = 0; i < 3; i++) {
        hyrx_message_t *ordered = hyrx_message_create("ordered", &order_payloads[i], 1);
        ASSERT(ordered != NULL);
        ASSERT(hyrx_engine_publish_to_queue(e, ordered, "cancel-order") == 1);
        hyrx_message_destroy(ordered);
    }
    uint64_t cancelling = hyrx_engine_consume(e, "cancel-order");
    ASSERT(cancelling != 0);
    int cancelling_idx = hyrx_engine_find_consumer(e, cancelling);
    ASSERT(cancelling_idx >= 0);
    e->consumers[cancelling_idx].prefetch = 3;
    for (uint32_t i = 0; i < 3; i++) {
        ASSERT(hyrx_engine_next_message(e, cancelling) == (uint64_t)(i + 1));
    }
    ASSERT(hyrx_engine_unregister_consumer(e, cancelling));

    uint64_t replacement = hyrx_engine_consume(e, "cancel-order");
    ASSERT(replacement != 0);
    for (uint32_t i = 0; i < 3; i++) {
        uint64_t redelivery = hyrx_engine_next_message(e, replacement);
        ASSERT(redelivery == (uint64_t)(i + 4));
        uint32_t ordered_len = 0;
        const uint8_t *ordered_payload = hyrx_engine_read_payload(e, replacement, redelivery, &ordered_len);
        ASSERT(ordered_payload != NULL && ordered_len == 1);
        ASSERT(ordered_payload[0] == order_payloads[i]);
        const hyrx_message_t *ordered_message = hyrx_engine_get_delivery(e, replacement, redelivery);
        ASSERT(ordered_message != NULL && ordered_message->delivery_count == 2);
        ASSERT(hyrx_engine_acknowledge(e, replacement, redelivery));
    }
    ASSERT(hyrx_engine_unregister_consumer(e, replacement));

    hyrx_engine_destroy(e);

    // Consumer identifiers must fail closed rather than wrap through zero.
    e = hyrx_engine_create();
    ASSERT(e != NULL);
    ASSERT(hyrx_engine_declare_queue(e, "id-wrap"));
    e->next_consumer_id = UINT64_MAX;
    ASSERT(hyrx_engine_consume(e, "id-wrap") == UINT64_MAX);
    ASSERT(hyrx_engine_consume(e, "id-wrap") == 0);
    ASSERT(e->consumer_count == 1);
    hyrx_engine_destroy(e);
    PASS();
}

static uint32_t hyrx_topic_test_random(uint32_t *state) {
    uint32_t x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    return x;
}

static uint32_t hyrx_topic_test_split(const char *input, char output[][8], uint32_t max_words) {
    uint32_t count = 0;
    const char *cursor = input;
    while (*cursor) {
        while (*cursor == '.') cursor++;
        if (!*cursor) break;
        if (count >= max_words) return max_words + 1u;
        uint32_t length = 0;
        while (cursor[length] && cursor[length] != '.') {
            if (length >= 7u) return max_words + 1u;
            output[count][length] = cursor[length];
            length++;
        }
        output[count][length] = 0;
        count++;
        cursor += length;
    }
    return count;
}

static int hyrx_topic_reference_match_words(
    char key[][8], uint32_t key_count,
    char pattern[][8], uint32_t pattern_count,
    uint32_t ki, uint32_t pi
) {
    if (pi == pattern_count) return ki == key_count;
    if (strcmp(pattern[pi], "#") == 0) {
        if (hyrx_topic_reference_match_words(key, key_count, pattern, pattern_count, ki, pi + 1u)) return 1;
        return ki < key_count && hyrx_topic_reference_match_words(
            key, key_count, pattern, pattern_count, ki + 1u, pi
        );
    }
    return ki < key_count &&
        (strcmp(pattern[pi], "*") == 0 || strcmp(pattern[pi], key[ki]) == 0) &&
        hyrx_topic_reference_match_words(key, key_count, pattern, pattern_count, ki + 1u, pi + 1u);
}

static int hyrx_topic_reference_match(const char *key_text, const char *pattern_text) {
    char key[8][8] = {{0}};
    char pattern[8][8] = {{0}};
    uint32_t key_count = hyrx_topic_test_split(key_text, key, 8);
    uint32_t pattern_count = hyrx_topic_test_split(pattern_text, pattern, 8);
    if (key_count > 8u || pattern_count > 8u) return 0;
    return hyrx_topic_reference_match_words(key, key_count, pattern, pattern_count, 0, 0);
}

static void test_topic_matcher_differential(void) {
    TEST("topic matcher: 40000 seeded differential cases");
    const uint32_t seeds[] = {0x12345678u, 0x9e3779b9u, 0xdeadbeefu, 0x31415926u};
    const char *key_words[] = {"a", "b", "c"};
    const char *pattern_words[] = {"a", "b", "c", "*", "#"};
    char key[64], pattern[64];
    for (uint32_t seed = 0; seed < 4; seed++) {
        uint32_t state = seeds[seed];
        for (uint32_t sample = 0; sample < 10000; sample++) {
            uint32_t key_count = 1u + hyrx_topic_test_random(&state) % 6u;
            uint32_t pattern_count = 1u + hyrx_topic_test_random(&state) % 6u;
            uint32_t key_used = 0, pattern_used = 0;
            for (uint32_t i = 0; i < key_count; i++) {
                const char *word = key_words[hyrx_topic_test_random(&state) % 3u];
                int written = snprintf(key + key_used, sizeof(key) - key_used, "%s%s", i ? "." : "", word);
                ASSERT(written > 0 && (uint32_t)written < sizeof(key) - key_used);
                key_used += (uint32_t)written;
            }
            for (uint32_t i = 0; i < pattern_count; i++) {
                const char *word = pattern_words[hyrx_topic_test_random(&state) % 5u];
                int written = snprintf(pattern + pattern_used, sizeof(pattern) - pattern_used, "%s%s", i ? "." : "", word);
                ASSERT(written > 0 && (uint32_t)written < sizeof(pattern) - pattern_used);
                pattern_used += (uint32_t)written;
            }
            ASSERT(hyrx_topic_match(key, pattern) == hyrx_topic_reference_match(key, pattern));
        }
    }
    PASS();
}

static void test_exchange(void) {
    TEST("exchange: direct/topic routing");
    hyrx_exchange_t *ex = hyrx_exchange_create("test-ex", HYRX_EXCHANGE_DIRECT);
    ASSERT(ex != NULL);

    hyrx_exchange_add_binding(ex, "q1", "orders");
    hyrx_exchange_add_binding(ex, "q2", "events");
    hyrx_exchange_add_binding(ex, "q3", "orders.*");

    // Direct match.
    char results[64][128];
    uint32_t n = hyrx_exchange_match(ex, "orders", results, 64);
    ASSERT(n == 1);
    ASSERT(strcmp(results[0], "q1") == 0);

    // No match.
    n = hyrx_exchange_match(ex, "other", results, 64);
    ASSERT(n == 0);

    // Test topic exchange.
    hyrx_exchange_t *topic = hyrx_exchange_create("topic-ex", HYRX_EXCHANGE_TOPIC);
    hyrx_exchange_add_binding(topic, "q-orders", "orders.*");
    hyrx_exchange_add_binding(topic, "q-all", "#");

    n = hyrx_exchange_match(topic, "orders.created", results, 64);
    ASSERT(n == 2); // matches "orders.*" and "#"

    n = hyrx_exchange_match(topic, "logs.error", results, 64);
    ASSERT(n == 1); // matches only "#"
    ASSERT(strcmp(results[0], "q-all") == 0);

    // Adversarial repeated '#' patterns must be evaluated with bounded work.
    n = hyrx_exchange_match(topic, "a.b.c.d.e.f.g.h", results, 64);
    (void)n;
    ASSERT(hyrx_topic_match("a.b.c.d.e.f.g.h", "#.#.#.#.#.#.#.#"));
    ASSERT(!hyrx_topic_match("a.b.c.d.e.f.g.h", "a.#.z"));

    hyrx_exchange_destroy(ex);
    hyrx_exchange_destroy(topic);
    PASS();
}

static void test_engine(void) {
    TEST("engine: full publish/consume cycle");
    hyrx_engine_t *e = hyrx_engine_create();
    ASSERT(e != NULL);

    // Default exchanges should exist.
    ASSERT(hyrx_engine_has_exchange(e, ""));
    ASSERT(hyrx_engine_has_exchange(e, "amq.direct"));
    ASSERT(!hyrx_engine_has_exchange(e, "amq.headers"));
    ASSERT(!hyrx_engine_declare_exchange(e, "unsupported-headers", HYRX_EXCHANGE_HEADERS));

    // Declare topology.
    ASSERT(hyrx_engine_declare_queue(e, "tasks"));
    ASSERT(hyrx_engine_declare_exchange(e, "my-ex", HYRX_EXCHANGE_TOPIC));
    ASSERT(hyrx_engine_bind_queue(e, "tasks", "my-ex", "task.#"));

    // Publish.
    hyrx_message_t *msg = hyrx_message_create("task.build", (uint8_t*)"payload1", 8);
    uint32_t routed = hyrx_engine_publish(e, msg, "my-ex");
    ASSERT(routed == 1);
    hyrx_message_destroy(msg);

    // Consume.
    uint64_t cid = hyrx_engine_consume(e, "tasks");
    ASSERT(cid > 0);

    uint64_t tag = hyrx_engine_next_message(e, cid);
    ASSERT(tag == 1); // first delivery tag

    uint32_t len;
    const uint8_t *payload = hyrx_engine_read_payload(e, cid, tag, &len);
    ASSERT(len == 8);
    ASSERT(memcmp(payload, "payload1", 8) == 0);

    ASSERT(hyrx_engine_acknowledge(e, cid, tag));

    // Stats.
    hyrx_engine_stats_t s = hyrx_engine_stats(e);
    ASSERT(s.messages_published == 1);
    ASSERT(s.messages_delivered == 1);
    ASSERT(s.messages_acknowledged == 1);
    ASSERT(s.active_queues == 1);
    ASSERT(s.active_consumers == 1);

    // Fan-out test.
    hyrx_engine_declare_queue(e, "tasks-copy");
    hyrx_engine_declare_exchange(e, "my-ex2", HYRX_EXCHANGE_TOPIC);
    hyrx_engine_bind_queue(e, "tasks", "my-ex2", "task.#");
    hyrx_engine_bind_queue(e, "tasks-copy", "my-ex2", "task.#");

    hyrx_message_t *msg2 = hyrx_message_create("task.deploy", (uint8_t*)"payload2", 8);
    ASSERT(msg2 != NULL);
    ASSERT(hyrx_message_set_header(msg2, "trace", "fanout-copy") == 0);
    msg2->message_id = 0x123456789abcdef0ULL;
    routed = hyrx_engine_publish(e, msg2, "my-ex2");
    ASSERT(routed == 2);
    hyrx_message_destroy(msg2);
    ASSERT(strcmp(hyrx_message_get_header(e->queues[0]->inbox[0], "trace"), "fanout-copy") == 0);
    ASSERT(strcmp(hyrx_message_get_header(e->queues[1]->inbox[0], "trace"), "fanout-copy") == 0);
    ASSERT(e->queues[0]->inbox[0]->message_id == 0x123456789abcdef0ULL);
    ASSERT(e->queues[1]->inbox[0]->message_id == 0x123456789abcdef0ULL);

    ASSERT(hyrx_engine_delete_queue(e, "tasks-copy") == 1);
    ASSERT(!hyrx_engine_has_queue(e, "tasks-copy"));
    ASSERT(hyrx_engine_delete_queue(e, "tasks") == 1);
    ASSERT(!hyrx_engine_has_queue(e, "tasks"));
    ASSERT(hyrx_engine_stats(e).active_consumers == 0);
    ASSERT(hyrx_engine_declare_queue(e, "tasks"));

    // Deleting a queue also removes its bindings; recreating the same name
    // must not silently reactivate stale bindings.
    hyrx_message_t *msg3 = hyrx_message_create("task.recreated", (uint8_t*)"payload3", 8);
    ASSERT(msg3 != NULL);
    ASSERT(hyrx_engine_publish(e, msg3, "my-ex2") == 0);
    hyrx_message_destroy(msg3);

    hyrx_engine_destroy(e);

    // Fan-out is atomic: a full destination must not receive only a subset.
    e = hyrx_engine_create_with_capacity(1);
    ASSERT(e != NULL);
    ASSERT(hyrx_engine_declare_queue(e, "full"));
    ASSERT(hyrx_engine_declare_queue(e, "available"));
    ASSERT(hyrx_engine_declare_exchange(e, "atomic-fanout", HYRX_EXCHANGE_FANOUT));
    ASSERT(hyrx_engine_bind_queue(e, "full", "atomic-fanout", ""));
    ASSERT(hyrx_engine_bind_queue(e, "available", "atomic-fanout", ""));
    hyrx_message_t *fill = hyrx_message_create("fill", (const uint8_t *)"x", 1);
    ASSERT(fill != NULL);
    ASSERT(hyrx_engine_publish_to_queue(e, fill, "full") == 1);
    hyrx_message_destroy(fill);
    hyrx_message_t *fanout = hyrx_message_create("fanout", (const uint8_t *)"y", 1);
    ASSERT(fanout != NULL);
    ASSERT(hyrx_engine_publish(e, fanout, "atomic-fanout") == 0);
    ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "full")]) == 1);
    ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "available")]) == 0);
    hyrx_message_destroy(fanout);
    hyrx_engine_destroy(e);

    // The 64-destination routing limit is explicit and fails closed.
    e = hyrx_engine_create_with_capacity(1);
    ASSERT(e != NULL);
    ASSERT(hyrx_engine_declare_exchange(e, "wide", HYRX_EXCHANGE_FANOUT));
    for (uint32_t i = 0; i < HYRX_EXCHANGE_MAX_RESULTS + 1u; i++) {
        char name[16];
        snprintf(name, sizeof(name), "wide-%u", i);
        ASSERT(hyrx_engine_declare_queue(e, name));
        ASSERT(hyrx_engine_bind_queue(e, name, "wide", ""));
    }
    fanout = hyrx_message_create("wide", (const uint8_t *)"z", 1);
    ASSERT(fanout != NULL);
    ASSERT(hyrx_engine_publish(e, fanout, "wide") == 0);
    for (uint32_t i = 0; i < HYRX_EXCHANGE_MAX_RESULTS + 1u; i++) {
        char name[16];
        snprintf(name, sizeof(name), "wide-%u", i);
        int idx = hyrx_engine_find_queue(e, name);
        ASSERT(idx >= 0 && hyrx_queue_total(e->queues[idx]) == 0);
    }
    hyrx_message_destroy(fanout);
    hyrx_engine_destroy(e);
    PASS();
}

static void test_wasm_export_contract(void) {
    TEST("wasm ABI: metadata round-trip and malformed-input rejection");
    ASSERT(hyrx_abi_version() == HYRX_WASM_ABI_VERSION);
    hyrx_clear_error();
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NONE);
    ASSERT(hyrx_init(8) == 1);
    ASSERT(hyrx_declare_queue("abi") == 1);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NONE);
    ASSERT(hyrx_declare_queue("abi") == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_ALREADY_EXISTS);
    ASSERT(hyrx_consume("missing") == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NOT_FOUND);
    ASSERT(hyrx_declare_exchange("headers-not-supported", HYRX_EXCHANGE_HEADERS) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_UNSUPPORTED);
    ASSERT(hyrx_declare_queue("empty-abi") == 1);
    uint64_t empty_consumer = hyrx_consume("empty-abi");
    ASSERT(empty_consumer != 0);
    ASSERT(hyrx_next_message(empty_consumer) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NO_MESSAGE);
    ASSERT(hyrx_unregister_consumer(empty_consumer) == 1);
    ASSERT(hyrx_declare_queue("prefetch-abi") == 1);
    const uint8_t first_body[] = {'A'};
    const uint8_t second_body[] = {'B'};
    ASSERT(hyrx_publish_to_queue("first", first_body, sizeof(first_body), "prefetch-abi") == 1);
    ASSERT(hyrx_publish_to_queue("second", second_body, sizeof(second_body), "prefetch-abi") == 1);
    ASSERT(hyrx_consume_with_prefetch("prefetch-abi", 0) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_INVALID_ARGUMENT);
    ASSERT(hyrx_consume_with_prefetch("prefetch-abi", HYRX_QUEUE_MAX_MESSAGES + 1u) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_LIMIT_EXCEEDED);
    uint64_t limited_consumer = hyrx_consume_with_prefetch("prefetch-abi", 1);
    ASSERT(limited_consumer != 0);
    uint64_t first_tag = hyrx_next_message(limited_consumer);
    ASSERT(first_tag == 1);
    ASSERT(hyrx_delivery_count(limited_consumer, first_tag) == 1);
    ASSERT(hyrx_next_message(limited_consumer) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_PREFETCH_LIMIT);
    ASSERT(hyrx_reject(limited_consumer, first_tag) == 1);
    uint64_t second_tag = hyrx_next_message(limited_consumer);
    ASSERT(second_tag == 2);
    ASSERT(hyrx_delivery_count(limited_consumer, second_tag) == 1);
    ASSERT(hyrx_acknowledge(limited_consumer, second_tag) == 1);
    uint64_t redelivered_tag = hyrx_next_message(limited_consumer);
    ASSERT(redelivered_tag == 3);
    ASSERT(hyrx_delivery_count(limited_consumer, redelivered_tag) == 2);
    ASSERT(hyrx_acknowledge(limited_consumer, redelivered_tag) == 1);
    ASSERT(hyrx_unregister_consumer(limited_consumer) == 1);

    ASSERT(hyrx_declare_queue("discard-abi") == 1);
    ASSERT(hyrx_publish_to_queue("discard", first_body, sizeof(first_body), "discard-abi") == 1);
    uint64_t discard_consumer = hyrx_consume("discard-abi");
    ASSERT(discard_consumer != 0);
    uint64_t discard_tag = hyrx_next_message(discard_consumer);
    ASSERT(discard_tag != 0);
    ASSERT(hyrx_discard(discard_consumer, discard_tag) == 1);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NONE);
    ASSERT(hyrx_get_queue_depth("discard-abi") == 0);
    ASSERT(hyrx_discard(discard_consumer, discard_tag) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_INVALID_DELIVERY);
    ASSERT(hyrx_unregister_consumer(discard_consumer) == 1);

    ASSERT(hyrx_declare_queue("batch-abi-a") == 1);
    ASSERT(hyrx_declare_queue("batch-abi-b") == 1);
    const char *batch_queues[] = {"batch-abi-a", "batch-abi-b"};
    ASSERT(hyrx_publish_to_queues_with_envelope(
        "headers.route", first_body, sizeof(first_body), batch_queues, 2,
        0x1020304050607080ULL, NULL, 0, NULL, 0
    ) == 2);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NONE);
    ASSERT(hyrx_get_queue_depth("batch-abi-a") == 1);
    ASSERT(hyrx_get_queue_depth("batch-abi-b") == 1);
    const char *invalid_batch[] = {"batch-abi-a", "missing-batch-queue"};
    ASSERT(hyrx_publish_to_queues_with_envelope(
        "headers.route", first_body, sizeof(first_body), invalid_batch, 2,
        0, NULL, 0, NULL, 0
    ) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NOT_FOUND);
    ASSERT(hyrx_get_queue_depth("batch-abi-a") == 1);
    ASSERT(hyrx_get_queue_depth("batch-abi-b") == 1);

    const uint8_t body[] = {0x00, 0x7f, 0x80, 0xff};
    const uint8_t headers[] = {
        'c','o','n','t','e','n','t','-','t','y','p','e',0,
        'a','p','p','l','i','c','a','t','i','o','n','/','o','c','t','e','t',0,
        'c','o','r','r','e','l','a','t','i','o','n','-','i','d',0,
        'p','a','y','m','e','n','t','=','z','a','-','0','0','0','0','4','2',0
    };
    ASSERT(hyrx_publish_to_queue_with_metadata(
        "wire", body, sizeof(body), "abi",
        0x123456789abcdef0ULL, headers, sizeof(headers)
    ) == 1);

    uint64_t consumer = hyrx_consume("abi");
    ASSERT(consumer != 0);
    uint64_t tag = hyrx_next_message(consumer);
    ASSERT(tag != 0);
    ASSERT(hyrx_delivery_message_id(consumer, tag) == 0x123456789abcdef0ULL);
    ASSERT(hyrx_delivery_count(consumer, tag) == 1);

    uint32_t header_size = hyrx_delivery_headers_size(consumer, tag);
    ASSERT(header_size == sizeof(headers));
    uint8_t encoded[128];
    ASSERT(header_size <= sizeof(encoded));
    ASSERT(hyrx_read_delivery_headers(consumer, tag, encoded, sizeof(encoded)) == header_size);
    ASSERT(memcmp(encoded, headers, sizeof(headers)) == 0);

    uint8_t decoded[sizeof(body)];
    ASSERT(hyrx_read_payload(consumer, tag, decoded, sizeof(decoded)) == sizeof(body));
    ASSERT(memcmp(decoded, body, sizeof(body)) == 0);
    ASSERT(hyrx_read_payload(consumer, tag, NULL, sizeof(decoded)) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_INVALID_ARGUMENT);
    uint8_t too_small[2] = {0xaa, 0xbb};
    ASSERT(hyrx_read_payload(consumer, tag, too_small, sizeof(too_small)) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_BUFFER_TOO_SMALL);
    ASSERT(too_small[0] == 0xaa && too_small[1] == 0xbb);
    ASSERT(hyrx_read_payload(consumer, tag, decoded, 0) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_BUFFER_TOO_SMALL);

    // Incomplete NUL-pair encodings are rejected without enqueueing a message.
    const uint8_t malformed[] = {'b','a','d',0,'v','a','l'};
    ASSERT(hyrx_publish_to_queue_with_metadata(
        "wire", body, sizeof(body), "abi", 7, malformed, sizeof(malformed)
    ) == 0);
    const uint8_t invalid_utf8[] = {'k',0,0xc0,0xaf,0};
    ASSERT(hyrx_publish_to_queue_with_metadata(
        "wire", body, sizeof(body), "abi", 8, invalid_utf8, sizeof(invalid_utf8)
    ) == 0);
    const uint8_t duplicate_keys[] = {'k',0,'1',0,'k',0,'2',0};
    ASSERT(hyrx_publish_to_queue_with_metadata(
        "wire", body, sizeof(body), "abi", 9, duplicate_keys, sizeof(duplicate_keys)
    ) == 0);
    ASSERT(hyrx_get_queue_depth("abi") == 0);

    ASSERT(hyrx_acknowledge(consumer, tag) == 1);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NONE);
    ASSERT(hyrx_unregister_consumer(consumer) == 1);

    // AMQP Basic content properties remain opaque, byte-exact message envelope data.
    const uint8_t content_properties[] = {0x00, 0x3c, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00};
    ASSERT(hyrx_publish_to_queue_with_envelope(
        "wire-properties", body, sizeof(body), "abi", 0xabcdef0123456789ULL,
        headers, sizeof(headers), content_properties, sizeof(content_properties)
    ) == 1);
    uint64_t properties_consumer = hyrx_consume("abi");
    ASSERT(properties_consumer != 0);
    uint64_t properties_tag = hyrx_next_message(properties_consumer);
    ASSERT(properties_tag != 0);
    ASSERT(hyrx_delivery_content_properties_size(properties_consumer, properties_tag) == sizeof(content_properties));
    ASSERT(hyrx_read_delivery_content_properties(properties_consumer, properties_tag,
        NULL, sizeof(content_properties)) == sizeof(content_properties));
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_INVALID_ARGUMENT);
    uint8_t short_properties[2] = {0xaa, 0xbb};
    ASSERT(hyrx_read_delivery_content_properties(properties_consumer, properties_tag,
        short_properties, sizeof(short_properties)) == sizeof(content_properties));
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_BUFFER_TOO_SMALL);
    ASSERT(short_properties[0] == 0xaa && short_properties[1] == 0xbb);
    uint8_t properties_readback[sizeof(content_properties)];
    ASSERT(hyrx_read_delivery_content_properties(properties_consumer, properties_tag,
        properties_readback, sizeof(properties_readback)) == sizeof(content_properties));
    ASSERT(memcmp(properties_readback, content_properties, sizeof(content_properties)) == 0);
    ASSERT(hyrx_delivery_message_id(properties_consumer, properties_tag) == 0xabcdef0123456789ULL);
    ASSERT(hyrx_acknowledge(properties_consumer, properties_tag) == 1);
    ASSERT(hyrx_unregister_consumer(properties_consumer) == 1);
    ASSERT(hyrx_publish_to_queue("purge-one", body, sizeof(body), "abi") == 1);
    ASSERT(hyrx_publish_to_queue("purge-two", body, sizeof(body), "abi") == 1);
    ASSERT(hyrx_purge_queue("abi") == 2);
    ASSERT(hyrx_get_queue_depth("abi") == 0);
    ASSERT(hyrx_purge_queue("missing-purge-queue") == 0xffffffffu);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NOT_FOUND);
    hyrx_stats(NULL, NULL, NULL, NULL, NULL, NULL); // Null output pointers are a no-op.
    // Reinitialisation is transactional: invalid configuration preserves the live engine.
    ASSERT(hyrx_init(HYRX_QUEUE_MAX_MESSAGES + 1u) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_INVALID_ARGUMENT);
    ASSERT(hyrx_has_queue("abi") == 1);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NONE);
    hyrx_shutdown();
    ASSERT(hyrx_delivery_message_id(consumer, tag) == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NOT_INITIALIZED);
    ASSERT(hyrx_delivery_headers_size(consumer, tag) == 0xffffffffu);
    ASSERT(hyrx_read_delivery_headers(consumer, tag, NULL, 0) == 0xffffffffu);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NOT_INITIALIZED);
    ASSERT(hyrx_purge_queue("abi") == 0xffffffffu);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NOT_INITIALIZED);
    PASS();
}

static void test_wasm_abi_allocation_failure(void) {
    TEST("wasm ABI: allocation failure rollback and recovery");

    hyrx_shutdown();
    ASSERT(hyrx_init(4) == 1);
    ASSERT(hyrx_declare_queue("abi-alloc-preserved") == 1);

    // The allocator hook is shared across translation units: fail every
    // allocation position while replacing a live engine through the raw ABI.
    for (long fail_after = 0; fail_after < 6; fail_after++) {
        hyrx_test_allocator_fail_after(fail_after);
        int result = hyrx_init(4);
        hyrx_test_allocator_reset();
        ASSERT(result == 0);
        ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_ALLOCATION_FAILED);
        ASSERT(hyrx_has_queue("abi-alloc-preserved") == 1);
        ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NONE);
    }

    // Exercise every allocation in raw queue creation and prove failed
    // declarations neither count nor become discoverable.
    for (long fail_after = 0; fail_after < 4; fail_after++) {
        hyrx_test_allocator_fail_after(fail_after);
        int result = hyrx_declare_queue("abi-alloc-queue");
        hyrx_test_allocator_reset();
        ASSERT(result == 0);
        ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_ALLOCATION_FAILED);
        ASSERT(hyrx_has_queue("abi-alloc-queue") == 0);
        ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NONE);
    }
    ASSERT(hyrx_declare_queue("abi-alloc-queue") == 1);

    // Exchange allocation failure must leave the exchange table unchanged.
    hyrx_test_allocator_fail_after(0);
    int exchange_result = hyrx_declare_exchange("abi-alloc-exchange", HYRX_EXCHANGE_DIRECT);
    hyrx_test_allocator_reset();
    ASSERT(exchange_result == 0);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_ALLOCATION_FAILED);
    ASSERT(hyrx_has_exchange("abi-alloc-exchange") == 0);

    // The raw allocator export must expose the failure through the same error
    // register used by the engine ABI.
    hyrx_test_allocator_fail_after(0);
    void *failed_allocation = hyrx_alloc(64);
    hyrx_test_allocator_reset();
    ASSERT(failed_allocation == NULL);
    ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_ALLOCATION_FAILED);

    const uint8_t payload[] = {0x41, 0x42, 0x43};
    const uint8_t headers[] = {'k', 0, 'v', 0};
    const uint8_t content_properties[] = {0x00, 0x3c, 0x00, 0x00, 0x00, 0x00};
    ASSERT(hyrx_declare_exchange("abi-alloc-direct", HYRX_EXCHANGE_DIRECT) == 1);
    ASSERT(hyrx_bind_queue("abi-alloc-queue", "abi-alloc-direct", "alloc.route") == 1);
    uint64_t published_before = 0, delivered = 0, acknowledged = 0, rejected = 0;
    uint32_t queues = 0, consumers = 0;
    hyrx_stats(&published_before, &delivered, &acknowledged, &rejected, &queues, &consumers);

    // Keep a live consumer and one outstanding delivery while injecting each
    // direct-publish allocation failure. A failed publish must not disturb the
    // already-delivered payload, its ownership, or any accounting.
    uint64_t live_consumer = hyrx_consume_with_prefetch("abi-alloc-queue", 1);
    ASSERT(live_consumer != 0);

    // Message construction, payload/property buffers and the single queue clone
    // allocate six objects; the clone retains immutable buffers by reference.
    for (long fail_after = 0; fail_after < 6; fail_after++) {
        ASSERT(hyrx_publish_to_queue_with_envelope(
            "baseline", payload, sizeof(payload), "abi-alloc-queue",
            0x1111111111111111ULL, headers, sizeof(headers), content_properties, sizeof(content_properties)
        ) == 1);
        // Read the committed baseline counter rather than deriving it; the
        // assertion below is specifically about mutation by the failed call.
        hyrx_stats(&published_before, &delivered, &acknowledged, &rejected, &queues, &consumers);

        uint64_t baseline_tag = hyrx_next_message(live_consumer);
        ASSERT(baseline_tag != 0);
        uint8_t baseline_readback[sizeof(payload)] = {0};
        ASSERT(hyrx_read_payload(live_consumer, baseline_tag, baseline_readback,
                                 sizeof(baseline_readback)) == sizeof(payload));
        ASSERT(memcmp(baseline_readback, payload, sizeof(payload)) == 0);

        uint64_t delivered_before = 0, acknowledged_before = 0;
        hyrx_stats(&published_before, &delivered_before, &acknowledged_before, &rejected, &queues, &consumers);
        hyrx_test_allocator_fail_after(fail_after);
        uint32_t result = hyrx_publish_to_queue_with_envelope(
            "alloc.route", payload, sizeof(payload), "abi-alloc-queue",
            0x123456789abcdef0ULL, headers, sizeof(headers), content_properties, sizeof(content_properties)
        );
        hyrx_test_allocator_reset();
        ASSERT(result == 0);
        ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_ALLOCATION_FAILED);
        ASSERT(hyrx_get_queue_depth("abi-alloc-queue") == 0);

        // The failed operation leaves the in-flight delivery readable and
        // acknowledgeable; no publication/delivery/settlement counter moves.
        memset(baseline_readback, 0, sizeof(baseline_readback));
        ASSERT(hyrx_read_payload(live_consumer, baseline_tag, baseline_readback,
                                 sizeof(baseline_readback)) == sizeof(payload));
        ASSERT(memcmp(baseline_readback, payload, sizeof(payload)) == 0);
        uint64_t published_after = 0, delivered_after = 0, acknowledged_after = 0;
        hyrx_stats(&published_after, &delivered_after, &acknowledged_after, &rejected, &queues, &consumers);
        ASSERT(published_after == published_before);
        ASSERT(delivered_after == delivered_before);
        ASSERT(acknowledged_after == acknowledged_before);

        ASSERT(hyrx_acknowledge(live_consumer, baseline_tag) == 1);
        hyrx_stats(&published_after, &delivered_after, &acknowledged_after, &rejected, &queues, &consumers);
        ASSERT(delivered_after == delivered_before);
        ASSERT(acknowledged_after == acknowledged_before + 1u);
    }
    ASSERT(hyrx_unregister_consumer(live_consumer) == 1);

    // Repeat through exchange routing with a live in-flight delivery. The
    // message/property buffers plus one routed envelope allocate six objects.
    live_consumer = hyrx_consume_with_prefetch("abi-alloc-queue", 1);
    ASSERT(live_consumer != 0);
    for (long fail_after = 0; fail_after < 6; fail_after++) {
        ASSERT(hyrx_publish_with_envelope(
            "alloc.route", payload, sizeof(payload), "abi-alloc-direct",
            0x2222222222222222ULL, headers, sizeof(headers), content_properties, sizeof(content_properties)
        ) == 1);
        hyrx_stats(&published_before, &delivered, &acknowledged, &rejected, &queues, &consumers);
        uint64_t baseline_tag = hyrx_next_message(live_consumer);
        ASSERT(baseline_tag != 0);
        uint8_t baseline_readback[sizeof(payload)] = {0};
        ASSERT(hyrx_read_payload(live_consumer, baseline_tag, baseline_readback,
                                 sizeof(baseline_readback)) == sizeof(payload));
        ASSERT(memcmp(baseline_readback, payload, sizeof(payload)) == 0);

        uint64_t delivered_before = 0, acknowledged_before = 0;
        hyrx_stats(&published_before, &delivered_before, &acknowledged_before, &rejected, &queues, &consumers);
        hyrx_test_allocator_fail_after(fail_after);
        uint32_t result = hyrx_publish_with_envelope(
            "alloc.route", payload, sizeof(payload), "abi-alloc-direct",
            0x123456789abcdef0ULL, headers, sizeof(headers), content_properties, sizeof(content_properties)
        );
        hyrx_test_allocator_reset();
        ASSERT(result == 0);
        ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_ALLOCATION_FAILED);
        ASSERT(hyrx_get_queue_depth("abi-alloc-queue") == 0);

        memset(baseline_readback, 0, sizeof(baseline_readback));
        ASSERT(hyrx_read_payload(live_consumer, baseline_tag, baseline_readback,
                                 sizeof(baseline_readback)) == sizeof(payload));
        ASSERT(memcmp(baseline_readback, payload, sizeof(payload)) == 0);
        uint64_t published_after = 0, delivered_after = 0, acknowledged_after = 0;
        hyrx_stats(&published_after, &delivered_after, &acknowledged_after, &rejected, &queues, &consumers);
        ASSERT(published_after == published_before);
        ASSERT(delivered_after == delivered_before);
        ASSERT(acknowledged_after == acknowledged_before);

        ASSERT(hyrx_acknowledge(live_consumer, baseline_tag) == 1);
        hyrx_stats(&published_after, &delivered_after, &acknowledged_after, &rejected, &queues, &consumers);
        ASSERT(delivered_after == delivered_before);
        ASSERT(acknowledged_after == acknowledged_before + 1u);
    }
    ASSERT(hyrx_unregister_consumer(live_consumer) == 1);

    ASSERT(hyrx_publish_to_queue_with_metadata(
        "alloc.route", payload, sizeof(payload), "abi-alloc-queue",
        0x123456789abcdef0ULL, headers, sizeof(headers)
    ) == 1);
    ASSERT(hyrx_get_queue_depth("abi-alloc-queue") == 1);
    hyrx_shutdown();
    hyrx_test_allocator_reset();
    PASS();
}

static void test_engine_counter_saturation(void) {
    TEST("engine counters and delivery count saturate rather than wrap");
    hyrx_engine_t *e = hyrx_engine_create_with_capacity(4);
    ASSERT(e != NULL);
    ASSERT(hyrx_engine_declare_queue(e, "saturation"));
    e->messages_published = ~(uint64_t)0;
    hyrx_message_t *m1 = hyrx_message_create("one", (const uint8_t *)"1", 1);
    ASSERT(m1 != NULL);
    ASSERT(hyrx_engine_publish_to_queue(e, m1, "saturation") == 1);
    hyrx_message_destroy(m1);
    ASSERT(e->messages_published == ~(uint64_t)0);

    uint64_t consumer = hyrx_engine_consume(e, "saturation");
    ASSERT(consumer != 0);
    e->messages_delivered = ~(uint64_t)0;
    uint64_t tag1 = hyrx_engine_next_message(e, consumer);
    ASSERT(tag1 != 0);
    ASSERT(e->messages_delivered == ~(uint64_t)0);
    e->messages_acknowledged = ~(uint64_t)0;
    ASSERT(hyrx_engine_acknowledge(e, consumer, tag1));
    ASSERT(e->messages_acknowledged == ~(uint64_t)0);

    hyrx_message_t *m2 = hyrx_message_create("two", (const uint8_t *)"2", 1);
    ASSERT(m2 != NULL);
    ASSERT(hyrx_engine_publish_to_queue(e, m2, "saturation") == 1);
    hyrx_message_destroy(m2);
    uint64_t tag2 = hyrx_engine_next_message(e, consumer);
    ASSERT(tag2 != 0);
    int uidx = hyrx_queue_find_unacked(e->queues[0], tag2);
    ASSERT(uidx >= 0);
    e->queues[0]->unacked[uidx].msg->delivery_count = 0xffffffffu;
    e->messages_rejected = ~(uint64_t)0;
    ASSERT(hyrx_engine_reject(e, consumer, tag2));
    ASSERT(e->messages_rejected == ~(uint64_t)0);
    uint64_t tag3 = hyrx_engine_next_message(e, consumer);
    ASSERT(tag3 != 0);
    uidx = hyrx_queue_find_unacked(e->queues[0], tag3);
    ASSERT(uidx >= 0);
    ASSERT(e->queues[0]->unacked[uidx].msg->delivery_count == 0xffffffffu);
    ASSERT(hyrx_engine_acknowledge(e, consumer, tag3));
    hyrx_engine_destroy(e);
    PASS();
}

static void test_interleaved_consumer_cancellation(void) {
    TEST("queue: cancel one interleaved consumer without disturbing another");
    hyrx_engine_t *e = hyrx_engine_create_with_capacity(8);
    ASSERT(e != NULL);
    ASSERT(hyrx_engine_declare_queue(e, "interleaved"));
    const uint8_t values[4] = {'A', 'B', 'C', 'D'};
    for (uint32_t i = 0; i < 4; i++) {
        hyrx_message_t *message = hyrx_message_create("ordered", &values[i], 1);
        ASSERT(message != NULL);
        ASSERT(hyrx_engine_publish_to_queue(e, message, "interleaved") == 1);
        hyrx_message_destroy(message);
    }
    uint64_t first = hyrx_engine_consume(e, "interleaved");
    uint64_t second = hyrx_engine_consume(e, "interleaved");
    ASSERT(first != 0 && second != 0);
    e->consumers[hyrx_engine_find_consumer(e, first)].prefetch = 2;
    e->consumers[hyrx_engine_find_consumer(e, second)].prefetch = 2;
    uint64_t first_a = hyrx_engine_next_message(e, first);
    uint64_t second_b = hyrx_engine_next_message(e, second);
    uint64_t first_c = hyrx_engine_next_message(e, first);
    uint64_t second_d = hyrx_engine_next_message(e, second);
    ASSERT(first_a == 1 && second_b == 2 && first_c == 3 && second_d == 4);
    ASSERT(hyrx_engine_unregister_consumer(e, first));

    uint64_t replacement = hyrx_engine_consume(e, "interleaved");
    ASSERT(replacement != 0);
    const uint8_t expected_requeued[2] = {'A', 'C'};
    for (uint32_t i = 0; i < 2; i++) {
        uint64_t tag = hyrx_engine_next_message(e, replacement);
        ASSERT(tag == (uint64_t)(i + 5));
        uint32_t len = 0;
        const uint8_t *payload = hyrx_engine_read_payload(e, replacement, tag, &len);
        ASSERT(payload != NULL && len == 1 && payload[0] == expected_requeued[i]);
        ASSERT(hyrx_engine_acknowledge(e, replacement, tag));
    }
    // The surviving consumer still owns its original B and D deliveries.
    uint32_t len_b = 0, len_d = 0;
    const uint8_t *payload_b = hyrx_engine_read_payload(e, second, second_b, &len_b);
    const uint8_t *payload_d = hyrx_engine_read_payload(e, second, second_d, &len_d);
    ASSERT(payload_b != NULL && len_b == 1 && payload_b[0] == 'B');
    ASSERT(payload_d != NULL && len_d == 1 && payload_d[0] == 'D');
    ASSERT(hyrx_engine_acknowledge(e, second, second_b));
    ASSERT(hyrx_engine_acknowledge(e, second, second_d));
    ASSERT(hyrx_engine_unregister_consumer(e, replacement));
    ASSERT(hyrx_engine_unregister_consumer(e, second));
    hyrx_engine_destroy(e);
    PASS();
}

static uint32_t hyrx_test_prng_next(uint32_t *state) {
    uint32_t x = *state;
    x ^= x << 13;
    x ^= x >> 17;
    x ^= x << 5;
    *state = x;
    return x;
}

typedef struct { uint64_t tag; uint32_t message_id; } hyrx_test_delivery_t;

static void test_engine_deterministic_state_machine(void) {
    TEST("engine: eight seeded 4096-operation reference-model traces");
    enum { CAPACITY = 16, PREFETCH = 4, OPERATIONS = 4096, MAX_IDS = 8192 };
    const uint32_t seeds[] = {0x6d2b79f5u, 0x1u, 0x9e3779b9u, 0x243f6a88u, 0xb7e15162u, 0xdeadbeefu, 0xa5a5a5a5u, 0x31415926u};
    for (uint32_t seed_index = 0; seed_index < sizeof(seeds) / sizeof(seeds[0]); seed_index++) {
    hyrx_engine_t *e = hyrx_engine_create_with_capacity(CAPACITY);
    ASSERT(e != NULL);
    ASSERT(hyrx_engine_declare_queue(e, "model"));
    uint64_t consumer = hyrx_engine_consume(e, "model");
    ASSERT(consumer != 0);
    int consumer_idx = hyrx_engine_find_consumer(e, consumer);
    ASSERT(consumer_idx >= 0);
    e->consumers[consumer_idx].prefetch = PREFETCH;

    uint32_t ready[CAPACITY];
    uint32_t ready_count = 0;
    uint32_t attempts[MAX_IDS] = {0};
    hyrx_test_delivery_t outstanding[PREFETCH];
    uint32_t outstanding_count = 0;
    uint32_t next_message_id = 1;
    uint64_t next_tag = 1;
    uint32_t random_state = seeds[seed_index];

    for (uint32_t step = 0; step < OPERATIONS; step++) {
        uint32_t choice = hyrx_test_prng_next(&random_state) % 5u;
        if (choice == 0) {
            uint32_t id = next_message_id++;
            ASSERT(id < MAX_IDS);
            hyrx_message_t *message = hyrx_message_create("model", (const uint8_t *)&id, sizeof(id));
            ASSERT(message != NULL);
            uint32_t result = hyrx_engine_publish_to_queue(e, message, "model");
            hyrx_message_destroy(message);
            if (ready_count + outstanding_count < CAPACITY) {
                ASSERT(result == 1);
                ready[ready_count++] = id;
            } else {
                ASSERT(result == 0);
            }
        } else if (choice == 1) {
            uint64_t tag = hyrx_engine_next_message(e, consumer);
            if (ready_count > 0 && outstanding_count < PREFETCH) {
                ASSERT(tag == next_tag++);
                uint32_t expected = ready[0];
                for (uint32_t i = 1; i < ready_count; i++) ready[i - 1] = ready[i];
                ready_count--;
                outstanding[outstanding_count++] = (hyrx_test_delivery_t){tag, expected};
                uint32_t len = 0, actual = 0;
                const uint8_t *payload = hyrx_engine_read_payload(e, consumer, tag, &len);
                ASSERT(payload != NULL && len == sizeof(actual));
                memcpy(&actual, payload, sizeof(actual));
                ASSERT(actual == expected);
                attempts[expected]++;
                const hyrx_message_t *delivered = hyrx_engine_get_delivery(e, consumer, tag);
                ASSERT(delivered != NULL && delivered->delivery_count == attempts[expected]);
            } else {
                ASSERT(tag == 0);
            }
        } else if (choice == 2 && outstanding_count > 0) {
            uint32_t selected = hyrx_test_prng_next(&random_state) % outstanding_count;
            uint64_t tag = outstanding[selected].tag;
            ASSERT(hyrx_engine_acknowledge(e, consumer, tag));
            for (uint32_t i = selected + 1; i < outstanding_count; i++) outstanding[i - 1] = outstanding[i];
            outstanding_count--;
        } else if (choice == 3 && outstanding_count > 0) {
            uint32_t selected = hyrx_test_prng_next(&random_state) % outstanding_count;
            uint64_t tag = outstanding[selected].tag;
            uint32_t id = outstanding[selected].message_id;
            ASSERT(hyrx_engine_reject(e, consumer, tag));
            for (uint32_t i = selected + 1; i < outstanding_count; i++) outstanding[i - 1] = outstanding[i];
            outstanding_count--;
            ASSERT(ready_count < CAPACITY);
            ready[ready_count++] = id;
        } else if (choice == 4 && outstanding_count > 0) {
            uint32_t selected = hyrx_test_prng_next(&random_state) % outstanding_count;
            uint64_t tag = outstanding[selected].tag;
            uint32_t expected = outstanding[selected].message_id;
            uint32_t len = 0, actual = 0;
            const uint8_t *payload = hyrx_engine_read_payload(e, consumer, tag, &len);
            ASSERT(payload != NULL && len == sizeof(actual));
            memcpy(&actual, payload, sizeof(actual));
            ASSERT(actual == expected);
        }

        hyrx_queue_t *queue = e->queues[hyrx_engine_find_queue(e, "model")];
        ASSERT(queue != NULL);
        ASSERT(hyrx_queue_depth(queue) == ready_count);
        ASSERT(hyrx_queue_total(queue) == ready_count + outstanding_count);
        ASSERT(queue->unacked_count == outstanding_count);
    }

    // Drain and verify the remaining reference state.
    while (outstanding_count > 0) {
        ASSERT(hyrx_engine_acknowledge(e, consumer, outstanding[0].tag));
        for (uint32_t i = 1; i < outstanding_count; i++) outstanding[i - 1] = outstanding[i];
        outstanding_count--;
    }
    while (ready_count > 0) {
        uint64_t tag = hyrx_engine_next_message(e, consumer);
        ASSERT(tag == next_tag++);
        uint32_t expected = ready[0];
        for (uint32_t i = 1; i < ready_count; i++) ready[i - 1] = ready[i];
        ready_count--;
        uint32_t len = 0, actual = 0;
        const uint8_t *payload = hyrx_engine_read_payload(e, consumer, tag, &len);
        ASSERT(payload != NULL && len == sizeof(actual));
        memcpy(&actual, payload, sizeof(actual));
        ASSERT(actual == expected);
        ASSERT(hyrx_engine_acknowledge(e, consumer, tag));
    }
    ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "model")]) == 0);
    ASSERT(hyrx_engine_unregister_consumer(e, consumer));
    hyrx_engine_destroy(e);
    }
    PASS();
}
static void test_allocation_failure_rollback(void) {
    TEST("engine: allocation failure rollback and recovery");

    // Fail each allocation position during engine construction: engine,
    // pool, and each of the four default exchanges. Partial construction
    // must unwind without exposing a live or partially counted engine.
    for (long fail_after = 0; fail_after < 6; fail_after++) {
        hyrx_test_allocator_fail_after(fail_after);
        hyrx_engine_t *failed = hyrx_engine_create_with_capacity(4);
        hyrx_test_allocator_reset();
        ASSERT(failed == NULL);
    }

    hyrx_engine_t *e = hyrx_engine_create_with_capacity(4);
    ASSERT(e != NULL);
    ASSERT(e->exchange_count == 4);
    ASSERT(e->queue_count == 0);

    // Exercise every queue constructor allocation boundary: queue record,
    // inbox, outbox and unacked array. Failed attempts must not increment
    // queue_count, leave a discoverable queue or poison later creation.
    for (long fail_after = 0; fail_after < 4; fail_after++) {
        hyrx_test_allocator_fail_after(fail_after);
        ASSERT(!hyrx_engine_declare_queue(e, "fault-queue"));
        hyrx_test_allocator_reset();
        ASSERT(e->queue_count == 0);
        ASSERT(!hyrx_engine_has_queue(e, "fault-queue"));
    }
    ASSERT(hyrx_engine_declare_queue(e, "fault-queue"));
    ASSERT(e->queue_count == 1);

    // Exchange creation failure must leave the exchange table untouched.
    uint32_t exchange_count = e->exchange_count;
    hyrx_test_allocator_fail_after(0);
    ASSERT(!hyrx_engine_declare_exchange(e, "fault-exchange", HYRX_EXCHANGE_DIRECT));
    hyrx_test_allocator_reset();
    ASSERT(e->exchange_count == exchange_count);
    ASSERT(!hyrx_engine_has_exchange(e, "fault-exchange"));
    ASSERT(hyrx_engine_declare_exchange(e, "fault-exchange", HYRX_EXCHANGE_DIRECT));

    // Fan-out publish must be atomic when either clone envelope allocation
    // fails. Both clones retain the original immutable buffers by reference.
    ASSERT(hyrx_engine_declare_queue(e, "fanout-a"));
    ASSERT(hyrx_engine_declare_queue(e, "fanout-b"));
    ASSERT(hyrx_engine_declare_exchange(e, "fanout-fault", HYRX_EXCHANGE_FANOUT));
    ASSERT(hyrx_engine_bind_queue(e, "fanout-a", "fanout-fault", ""));
    ASSERT(hyrx_engine_bind_queue(e, "fanout-b", "fanout-fault", ""));
    const uint8_t payload[] = {0x10, 0x20, 0x30, 0x40};
    hyrx_message_t *message = hyrx_message_create("", payload, sizeof(payload));
    ASSERT(message != NULL);
    message->message_id = 0x123456789abcdef0ULL;
    ASSERT(hyrx_message_set_header(message, "idempotency-key", "allocation-failure") == 0);
    const uint8_t message_properties[] = {0x00, 0x3c, 0x00, 0x00, 0x00, 0x00};
    ASSERT(hyrx_message_set_content_properties(message, message_properties, sizeof(message_properties)) == 0);
    for (long fail_after = 0; fail_after < 2; fail_after++) {
        hyrx_test_allocator_fail_after(fail_after);
        uint32_t result = hyrx_engine_publish(e, message, "fanout-fault");
        hyrx_test_allocator_reset();
        ASSERT(result == 0);
        ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "fanout-a")]) == 0);
        ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "fanout-b")]) == 0);
        ASSERT(e->messages_published == 0);
    }
    ASSERT(hyrx_engine_publish(e, message, "fanout-fault") == 2);
    ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "fanout-a")]) == 1);
    ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "fanout-b")]) == 1);

    // Single-queue publish must also leave the queue and counters unchanged
    // when any allocation in the message clone fails.
    ASSERT(hyrx_engine_declare_queue(e, "single-fault"));
    uint64_t published_before_single = e->messages_published;
    for (long fail_after = 0; fail_after < 1; fail_after++) {
        hyrx_test_allocator_fail_after(fail_after);
        uint32_t result = hyrx_engine_publish_to_queue(e, message, "single-fault");
        hyrx_test_allocator_reset();
        ASSERT(result == 0);
        ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "single-fault")]) == 0);
        ASSERT(e->messages_published == published_before_single);
    }
    ASSERT(hyrx_engine_publish_to_queue(e, message, "single-fault") == 1);
    ASSERT(hyrx_queue_total(e->queues[hyrx_engine_find_queue(e, "single-fault")]) == 1);
    hyrx_message_destroy(message);

    hyrx_engine_destroy(e);
    hyrx_test_allocator_reset();
    PASS();
}

static void test_resource_limits_and_lifecycle(void) {
    TEST("engine: topology limits and repeated lifecycle");
    hyrx_engine_t *e = hyrx_engine_create_with_capacity(1);
    ASSERT(e != NULL);

    // The four protocol/default exchanges are already installed.
    for (uint32_t i = 4; i < HYRX_ENGINE_MAX_EXCHANGES; i++) {
        char name[32];
        snprintf(name, sizeof(name), "exchange-%u", i);
        ASSERT(hyrx_engine_declare_exchange(e, name, HYRX_EXCHANGE_DIRECT));
    }
    ASSERT(e->exchange_count == HYRX_ENGINE_MAX_EXCHANGES);
    ASSERT(!hyrx_engine_declare_exchange(e, "one-too-many", HYRX_EXCHANGE_DIRECT));
    ASSERT(e->exchange_count == HYRX_ENGINE_MAX_EXCHANGES);

    // Queue topology reaches its documented limit and then fails closed.
    for (uint32_t i = 0; i < HYRX_ENGINE_MAX_QUEUES; i++) {
        char name[32];
        snprintf(name, sizeof(name), "queue-%u", i);
        ASSERT(hyrx_engine_declare_queue(e, name));
    }
    ASSERT(e->queue_count == HYRX_ENGINE_MAX_QUEUES);
    ASSERT(!hyrx_engine_declare_queue(e, "queue-overflow"));
    ASSERT(e->queue_count == HYRX_ENGINE_MAX_QUEUES);

    // Consumer exhaustion must not write beyond the fixed consumer array.
    for (uint32_t i = 0; i < HYRX_ENGINE_MAX_CONSUMERS; i++) {
        ASSERT(hyrx_engine_consume(e, "queue-0") != 0);
    }
    ASSERT(e->consumer_count == HYRX_ENGINE_MAX_CONSUMERS);
    ASSERT(hyrx_engine_consume(e, "queue-0") == 0);
    ASSERT(e->consumer_count == HYRX_ENGINE_MAX_CONSUMERS);
    hyrx_engine_destroy(e);

    // Binding capacity is independently bounded.
    hyrx_exchange_t *exchange = hyrx_exchange_create("binding-limit", HYRX_EXCHANGE_DIRECT);
    ASSERT(exchange != NULL);
    for (uint32_t i = 0; i < HYRX_EXCHANGE_MAX_BINDINGS; i++) {
        char key[32];
        snprintf(key, sizeof(key), "key-%u", i);
        ASSERT(hyrx_exchange_add_binding(exchange, "queue", key));
    }
    ASSERT(exchange->binding_count == HYRX_EXCHANGE_MAX_BINDINGS);
    ASSERT(!hyrx_exchange_add_binding(exchange, "queue", "overflow"));
    ASSERT(exchange->binding_count == HYRX_EXCHANGE_MAX_BINDINGS);
    hyrx_exchange_destroy(exchange);

    // Repeated C-ABI init/shutdown must not retain stale topology or state.
    for (uint32_t cycle = 0; cycle < 128; cycle++) {
        ASSERT(hyrx_init(2) == 1);
        ASSERT(hyrx_declare_queue("lifecycle") == 1);
        ASSERT(hyrx_get_queue_depth("lifecycle") == 0);
        hyrx_shutdown();
        ASSERT(hyrx_has_queue("lifecycle") == 0);
        ASSERT(hyrx_last_error() == HYRX_WASM_ERROR_NOT_INITIALIZED);
    }
    PASS();
}

int main(void) {
    printf("Hyrx WASM — Native Tests\n");
    printf("========================\n\n");

    test_buffer();
    test_pool();
    test_message();
    test_queue();
    test_exchange();
    test_topic_matcher_differential();
    test_engine();
    test_engine_indexes();
    test_engine_discard();
    test_engine_batch_publish();
    test_engine_consumer_lifecycle();
    test_engine_counter_saturation();
    test_interleaved_consumer_cancellation();
    test_engine_deterministic_state_machine();
    test_wasm_export_contract();
    test_wasm_abi_allocation_failure();
    test_resource_limits_and_lifecycle();
    test_allocation_failure_rollback();

    printf("\n========================\n");
    printf("Results: %d passed, %d failed\n", tests_passed, tests_failed);
    return tests_failed > 0 ? 1 : 0;
}
