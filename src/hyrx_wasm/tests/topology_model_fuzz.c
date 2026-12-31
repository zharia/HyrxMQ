#include "engine.h"
#include <stddef.h>
#include <stdint.h>
#include <string.h>

/* Independent topology/routing oracle: four queues, three exchange types,
 * mutable bindings and queue/exchange delete/recreate transitions. */
#define TOPO_QUEUES 4u
#define TOPO_CAPACITY 8u
#define TOPO_PATTERNS 4u
#define TOPO_KEYS 4u
#define TOPO_MAX_OPS 256u

static const char *queue_names[TOPO_QUEUES] = {
    "topo-q0", "topo-q1", "topo-q2", "topo-q3"
};
static const char *exchange_names[3] = {
    "topo.topic", "topo.direct", "topo.fanout"
};
static const char *topic_patterns[TOPO_PATTERNS] = {
    "orders.#", "orders.*.created", "*.created", "events.#"
};
static const char *direct_keys[TOPO_KEYS] = {
    "orders.created", "orders.cancelled", "events.created", "events"
};
static const char *routing_keys[TOPO_KEYS] = {
    "orders.created", "orders.eu.created", "orders.eu.cancelled", "events.created"
};

/* Small independent AMQP topic matcher. It intentionally does not call the
 * production matcher: the oracle tokenises and evaluates its own DP table. */
static uint32_t split_words(const char *s, char out[16][32]) {
    uint32_t n = 0;
    while (*s) {
        while (*s == '.') s++;
        if (!*s) break;
        if (n == 16u) return 17u;
        uint32_t k = 0;
        while (*s && *s != '.') {
            if (k < 31u) out[n][k++] = *s;
            s++;
        }
        out[n][k] = 0;
        n++;
    }
    return n;
}
static int topic_dp(const char key[16][32], uint32_t kn,
                    const char pat[16][32], uint32_t pn) {
    uint8_t dp[17][17] = {{0}};
    dp[0][0] = 1;
    for (uint32_t p = 0; p < pn; p++) {
        for (uint32_t k = 0; k <= kn; k++) {
            if (!dp[p][k]) continue;
            if (strcmp(pat[p], "#") == 0) {
                dp[p + 1u][k] = 1;
                if (k < kn) dp[p][k + 1u] = 1;
            } else if (k < kn &&
                       (strcmp(pat[p], "*") == 0 || strcmp(pat[p], key[k]) == 0)) {
                dp[p + 1u][k + 1u] = 1;
            }
        }
    }
    return dp[pn][kn] != 0;
}
static int independent_topic_match(const char *key, const char *pattern) {
    char kw[16][32] = {{0}}, pw[16][32] = {{0}};
    uint32_t kn = split_words(key, kw), pn = split_words(pattern, pw);
    if (kn > 16u || pn > 16u) return 0;
    return topic_dp((const char (*)[32])kw, kn, (const char (*)[32])pw, pn);
}
static const char *binding_key(uint32_t ex, uint32_t pattern) {
    if (ex == 0u) return topic_patterns[pattern];
    if (ex == 1u) return direct_keys[pattern];
    return "";
}
static int check_state(const hyrx_engine_t *e, const uint8_t bound[3][4][4],
                       const uint32_t depth[4]) {
    if (!e || e->queue_count != TOPO_QUEUES) return 0;
    for (uint32_t q = 0; q < TOPO_QUEUES; q++) {
        int qi = hyrx_engine_find_queue(e, queue_names[q]);
        if (qi < 0 || hyrx_queue_depth(e->queues[qi]) != depth[q] ||
            hyrx_queue_total(e->queues[qi]) != depth[q] || depth[q] > TOPO_CAPACITY) return 0;
    }
    for (uint32_t ex = 0; ex < 3u; ex++) {
        int ei = hyrx_engine_find_exchange(e, exchange_names[ex]);
        if (ei < 0) return 0;
        const hyrx_exchange_t *actual = e->exchanges[ei];
        uint32_t expected_count = 0;
        for (uint32_t q = 0; q < TOPO_QUEUES; q++)
            for (uint32_t p = 0; p < TOPO_PATTERNS; p++)
                if (ex != 2u || p == 0u) expected_count += bound[ex][q][p] != 0;
        if (actual->binding_count != expected_count) return 0;
        for (uint32_t q = 0; q < TOPO_QUEUES; q++) {
            for (uint32_t p = 0; p < TOPO_PATTERNS; p++) {
                if (ex == 2u && p != 0u) continue; /* fanout key is always empty */
                uint32_t found = 0;
                for (uint32_t b = 0; b < actual->binding_count; b++) {
                    if (strcmp(actual->bindings[b].queue_name, queue_names[q]) == 0 &&
                        strcmp(actual->bindings[b].routing_key, binding_key(ex, p)) == 0) found++;
                }
                if (found != (bound[ex][q][p] ? 1u : 0u)) return 0;
            }
        }
    }
    return 1;
}
static uint32_t expected_destinations(uint32_t ex, uint32_t key_index,
                                      const uint8_t bound[3][4][4],
                                      uint32_t destinations[4]) {
    uint32_t count = 0;
    for (uint32_t q = 0; q < TOPO_QUEUES; q++) {
        int match = 0;
        for (uint32_t p = 0; p < TOPO_PATTERNS; p++) {
            if (!bound[ex][q][p]) continue;
            if (ex == 2u ||
                (ex == 1u && strcmp(direct_keys[p], direct_keys[key_index]) == 0) ||
                (ex == 0u && independent_topic_match(routing_keys[key_index], topic_patterns[p]))) {
                match = 1;
                break;
            }
        }
        if (match) destinations[count++] = q;
    }
    return count;
}
static void publish_and_compare(hyrx_engine_t *e, uint32_t ex, uint32_t key_index,
                                uint64_t message_id, uint8_t bound[3][4][4],
                                uint32_t depth[4]) {
    uint32_t destinations[4] = {0};
    uint32_t count = expected_destinations(ex, key_index, bound, destinations);
    int capacity_ok = 1;
    for (uint32_t i = 0; i < count; i++)
        if (depth[destinations[i]] >= TOPO_CAPACITY) capacity_ok = 0;
    uint8_t payload[8];
    memcpy(payload, &message_id, sizeof(message_id));
    const char *message_key = ex == 1u ? direct_keys[key_index] : routing_keys[key_index];
    hyrx_message_t *msg = hyrx_message_create(message_key, payload, sizeof(payload));
    if (!msg) __builtin_trap();
    msg->message_id = message_id;
    uint32_t actual = hyrx_engine_publish(e, msg, exchange_names[ex]);
    hyrx_message_destroy(msg);
    uint32_t expected = (count && capacity_ok) ? count : 0u;
    if (actual != expected) __builtin_trap();
    if (expected) for (uint32_t i = 0; i < count; i++) depth[destinations[i]]++;
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    if (!data || size < 4u) return 0;
    hyrx_engine_t *e = hyrx_engine_create_with_capacity(TOPO_CAPACITY);
    if (!e) return 0;
    uint8_t bound[3][4][4] = {{{0}}};
    uint32_t depth[4] = {0};
    uint64_t next_id = 1;
    for (uint32_t q = 0; q < TOPO_QUEUES; q++)
        if (!hyrx_engine_declare_queue(e, queue_names[q])) goto done;
    if (!hyrx_engine_declare_exchange(e, exchange_names[0], HYRX_EXCHANGE_TOPIC) ||
        !hyrx_engine_declare_exchange(e, exchange_names[1], HYRX_EXCHANGE_DIRECT) ||
        !hyrx_engine_declare_exchange(e, exchange_names[2], HYRX_EXCHANGE_FANOUT)) goto done;

    size_t operations = size / 4u;
    if (operations > TOPO_MAX_OPS) operations = TOPO_MAX_OPS;
    for (size_t op = 0; op < operations; op++) {
        const uint8_t *v = data + op * 4u;
        uint32_t action = v[0] % 8u;
        uint32_t q = v[1] % TOPO_QUEUES;
        uint32_t ex = v[2] % 3u;
        uint32_t p = v[3] % TOPO_PATTERNS;
        /* Fanout has one empty routing key per queue; do not model the
         * same (queue, empty-key) binding as four distinct bindings. */
        if (ex == 2u) p = 0u;
        const char *key = binding_key(ex, p);
        switch (action) {
            case 0: { /* Bind: duplicate attempts must not alter topology. */
                int expected = !bound[ex][q][p];
                int actual = hyrx_engine_bind_queue(e, queue_names[q], exchange_names[ex], key);
                if (actual != expected) __builtin_trap();
                if (expected) bound[ex][q][p] = 1;
                break;
            }
            case 1: { /* Unbind exactly one binding. */
                int expected = bound[ex][q][p] != 0;
                int actual = hyrx_engine_unbind_queue(e, queue_names[q], exchange_names[ex], key);
                if (actual != expected) __builtin_trap();
                if (expected) bound[ex][q][p] = 0;
                break;
            }
            case 2: { /* Queue deletion drops its contents and every exchange binding. */
                int removed = hyrx_engine_delete_queue(e, queue_names[q]);
                if (removed != (int)depth[q] || !hyrx_engine_declare_queue(e, queue_names[q]))
                    __builtin_trap();
                depth[q] = 0;
                for (uint32_t x = 0; x < 3u; x++)
                    for (uint32_t i = 0; i < TOPO_PATTERNS; i++) bound[x][q][i] = 0;
                break;
            }
            case 3: { /* Exchange recreation must not retain stale bindings. */
                if (hyrx_engine_delete_exchange(e, exchange_names[ex]) != 0) __builtin_trap();
                hyrx_exchange_type_t type = ex == 0u ? HYRX_EXCHANGE_TOPIC :
                    (ex == 1u ? HYRX_EXCHANGE_DIRECT : HYRX_EXCHANGE_FANOUT);
                if (!hyrx_engine_declare_exchange(e, exchange_names[ex], type)) __builtin_trap();
                for (uint32_t qi = 0; qi < TOPO_QUEUES; qi++)
                    for (uint32_t i = 0; i < TOPO_PATTERNS; i++) bound[ex][qi][i] = 0;
                break;
            }
            case 4: publish_and_compare(e, 0u, p, next_id++, bound, depth); break;
            case 5: publish_and_compare(e, 1u, p, next_id++, bound, depth); break;
            case 6: publish_and_compare(e, 2u, p, next_id++, bound, depth); break;
            case 7: { /* Invalid/duplicate topology operations are non-mutating. */
                (void)hyrx_engine_bind_queue(e, "missing-queue", exchange_names[ex], key);
                (void)hyrx_engine_unbind_queue(e, "missing-queue", exchange_names[ex], key);
                (void)hyrx_engine_declare_queue(e, queue_names[q]);
                break;
            }
        }
        if (!check_state(e, (const uint8_t (*)[4][4])bound, depth)) __builtin_trap();
    }
done:
    hyrx_engine_destroy(e);
    return 0;
}
