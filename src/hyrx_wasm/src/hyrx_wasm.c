/// Hyrx WASM — Export layer: C functions exported to WebAssembly.
///
/// These functions are the ABI boundary between WASM and JavaScript.
/// Each function uses a global engine instance (single-threaded WASM).

#include "engine.h"
#include "hyrx_wasm.h"

// ---- Global engine instance ----

static hyrx_engine_t *g_engine = NULL;
static uint32_t g_last_error = HYRX_WASM_ERROR_NONE;
static inline void hyrx_set_error(hyrx_wasm_error_t error) { g_last_error = (uint32_t)error; }
uint32_t hyrx_last_error(void) { return g_last_error; }
void hyrx_clear_error(void) { g_last_error = HYRX_WASM_ERROR_NONE; }

// ---- WASM Exported Functions ----

uint32_t hyrx_abi_version(void) {
    return HYRX_WASM_ABI_VERSION;
}

// Explicit allocator exports used by the JavaScript host. The allocator
// grows linear memory when necessary and reuses freed blocks.
void *hyrx_alloc(uint32_t size) {
    void *ptr = malloc((size_t)size);
    if (!ptr) hyrx_set_error(HYRX_WASM_ERROR_ALLOCATION_FAILED);
    return ptr;
}

void hyrx_free(void *ptr) {
    free(ptr);
}


/// Initialize the engine. Returns 1 on success.
int hyrx_init(uint32_t queue_capacity) {
    if (queue_capacity > HYRX_QUEUE_MAX_MESSAGES) {
        hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT);
        return 0;
    }
    hyrx_engine_t *replacement = hyrx_engine_create_with_capacity(queue_capacity);
    if (!replacement) {
        hyrx_set_error(HYRX_WASM_ERROR_ALLOCATION_FAILED);
        return 0;
    }
    hyrx_engine_t *previous = g_engine;
    g_engine = replacement;
    if (previous) hyrx_engine_destroy(previous);
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return 1;
}

/// Shutdown and free the engine.
void hyrx_shutdown(void) {
    if (g_engine) { hyrx_engine_destroy(g_engine); g_engine = NULL; }
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
}

/// Declare an exchange. type: 0=direct,1=fanout,2=topic,3=headers.
int hyrx_declare_exchange(const char *name, int type) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!name || type < HYRX_EXCHANGE_DIRECT || type > HYRX_EXCHANGE_TOPIC) {
        hyrx_set_error(type == HYRX_EXCHANGE_HEADERS ? HYRX_WASM_ERROR_UNSUPPORTED : HYRX_WASM_ERROR_INVALID_ARGUMENT);
        return 0;
    }
    if (hyrx_engine_find_exchange(g_engine, name) >= 0) { hyrx_set_error(HYRX_WASM_ERROR_ALREADY_EXISTS); return 0; }
    if (g_engine->exchange_count >= HYRX_ENGINE_MAX_EXCHANGES) { hyrx_set_error(HYRX_WASM_ERROR_CAPACITY_EXCEEDED); return 0; }
    int result = hyrx_engine_declare_exchange(g_engine, name, (hyrx_exchange_type_t)type);
    hyrx_set_error(result ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_ALLOCATION_FAILED);
    return result;
}

/// Declare a queue.
int hyrx_declare_queue(const char *name) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!name) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0; }
    if (hyrx_engine_find_queue(g_engine, name) >= 0) { hyrx_set_error(HYRX_WASM_ERROR_ALREADY_EXISTS); return 0; }
    if (g_engine->queue_count >= HYRX_ENGINE_MAX_QUEUES) { hyrx_set_error(HYRX_WASM_ERROR_CAPACITY_EXCEEDED); return 0; }
    int result = hyrx_engine_declare_queue(g_engine, name);
    hyrx_set_error(result ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_ALLOCATION_FAILED);
    return result;
}

/// Bind a queue to an exchange.
int hyrx_bind_queue(const char *queue_name, const char *exchange_name, const char *routing_key) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!queue_name || !exchange_name || !routing_key) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0; }
    int q_idx = hyrx_engine_find_queue(g_engine, queue_name);
    int ex_idx = hyrx_engine_find_exchange(g_engine, exchange_name);
    if (q_idx < 0 || ex_idx < 0) { hyrx_set_error(HYRX_WASM_ERROR_NOT_FOUND); return 0; }
    hyrx_exchange_t *ex = g_engine->exchanges[ex_idx];
    for (uint32_t i = 0; i < ex->binding_count; i++) {
        if (strcmp(ex->bindings[i].queue_name, queue_name) == 0 &&
            strcmp(ex->bindings[i].routing_key, routing_key) == 0) {
            hyrx_set_error(HYRX_WASM_ERROR_ALREADY_EXISTS);
            return 0;
        }
    }
    if (ex->binding_count >= HYRX_EXCHANGE_MAX_BINDINGS) { hyrx_set_error(HYRX_WASM_ERROR_CAPACITY_EXCEEDED); return 0; }
    int result = hyrx_engine_bind_queue(g_engine, queue_name, exchange_name, routing_key);
    hyrx_set_error(result ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_INVALID_ARGUMENT);
    return result;
}

/// Unbind a queue from an exchange.
int hyrx_unbind_queue(const char *queue_name, const char *exchange_name, const char *routing_key) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!queue_name || !exchange_name || !routing_key) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0; }
    if (hyrx_engine_find_exchange(g_engine, exchange_name) < 0) { hyrx_set_error(HYRX_WASM_ERROR_NOT_FOUND); return 0; }
    int result = hyrx_engine_unbind_queue(g_engine, queue_name, exchange_name, routing_key);
    hyrx_set_error(result ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_NOT_FOUND);
    return result;
}

/// Delete a queue. Returns message count or -1.
uint32_t hyrx_purge_queue(const char *name) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0xffffffffu; }
    if (!name) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0xffffffffu; }
    uint32_t result = hyrx_engine_purge_queue(g_engine, name);
    if (result == 0xffffffffu) { hyrx_set_error(HYRX_WASM_ERROR_NOT_FOUND); return 0xffffffffu; }
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return result;
}

int hyrx_delete_queue(const char *name) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return -1; }
    if (!name) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return -1; }
    int result = hyrx_engine_delete_queue(g_engine, name);
    hyrx_set_error(result < 0 ? HYRX_WASM_ERROR_NOT_FOUND : HYRX_WASM_ERROR_NONE);
    return result;
}

/// Delete an exchange. Returns 0 or -1.
int hyrx_delete_exchange(const char *name) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return -1; }
    if (!name) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return -1; }
    int result = hyrx_engine_delete_exchange(g_engine, name);
    hyrx_set_error(result < 0 ? HYRX_WASM_ERROR_NOT_FOUND : HYRX_WASM_ERROR_NONE);
    return result;
}

/// Check if a queue exists.
int hyrx_has_queue(const char *name) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!name) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0; }
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return hyrx_engine_has_queue(g_engine, name);
}

/// Check if an exchange exists.
int hyrx_has_exchange(const char *name) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!name) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0; }
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return hyrx_engine_has_exchange(g_engine, name);
}

/// Validate canonical UTF-8 (reject overlong forms, surrogates and values above U+10FFFF).
static int hyrx_wasm_valid_utf8(const uint8_t *bytes, uint32_t length) {
    if (length > 0 && !bytes) return 0;
    uint32_t i = 0;
    while (i < length) {
        uint8_t a = bytes[i++];
        if (a <= 0x7fu) continue;
        if (a >= 0xc2u && a <= 0xdfu) {
            if (i >= length || (bytes[i++] & 0xc0u) != 0x80u) return 0;
        } else if (a == 0xe0u) {
            if (i + 1u >= length || bytes[i] < 0xa0u || bytes[i] > 0xbfu ||
                (bytes[i + 1u] & 0xc0u) != 0x80u) return 0;
            i += 2u;
        } else if ((a >= 0xe1u && a <= 0xecu) || (a >= 0xeeu && a <= 0xefu)) {
            if (i + 1u >= length || (bytes[i] & 0xc0u) != 0x80u ||
                (bytes[i + 1u] & 0xc0u) != 0x80u) return 0;
            i += 2u;
        } else if (a == 0xedu) {
            if (i + 1u >= length || bytes[i] < 0x80u || bytes[i] > 0x9fu ||
                (bytes[i + 1u] & 0xc0u) != 0x80u) return 0;
            i += 2u;
        } else if (a == 0xf0u) {
            if (i + 2u >= length || bytes[i] < 0x90u || bytes[i] > 0xbfu ||
                (bytes[i + 1u] & 0xc0u) != 0x80u ||
                (bytes[i + 2u] & 0xc0u) != 0x80u) return 0;
            i += 3u;
        } else if (a >= 0xf1u && a <= 0xf3u) {
            if (i + 2u >= length || (bytes[i] & 0xc0u) != 0x80u ||
                (bytes[i + 1u] & 0xc0u) != 0x80u ||
                (bytes[i + 2u] & 0xc0u) != 0x80u) return 0;
            i += 3u;
        } else if (a == 0xf4u) {
            if (i + 2u >= length || bytes[i] < 0x80u || bytes[i] > 0x8fu ||
                (bytes[i + 1u] & 0xc0u) != 0x80u ||
                (bytes[i + 2u] & 0xc0u) != 0x80u) return 0;
            i += 3u;
        } else {
            return 0;
        }
    }
    return 1;
}

#define HYRX_WASM_MAX_HEADER_BLOB_BYTES (HYRX_MAX_HEADERS * (128u + 1u + 256u + 1u))
#define HYRX_WASM_MAX_CONTENT_PROPERTIES_BYTES (1024u * 1024u)

/// Apply the stable WASM metadata wire representation:
/// repeated UTF-8 key NUL value NUL pairs, capped to the message header limits.
static int hyrx_wasm_apply_metadata(
    hyrx_message_t *msg, uint64_t message_id,
    const uint8_t *blob, uint32_t blob_len
) {
    if (!msg || (blob_len > 0 && !blob) || blob_len > HYRX_WASM_MAX_HEADER_BLOB_BYTES) return 0;
    msg->message_id = message_id;
    uint32_t offset = 0;
    while (offset < blob_len) {
        uint32_t key_start = offset;
        while (offset < blob_len && blob[offset] != 0) offset++;
        if (offset >= blob_len) return 0;
        uint32_t key_len = offset - key_start;
        offset++;

        uint32_t value_start = offset;
        while (offset < blob_len && blob[offset] != 0) offset++;
        if (offset >= blob_len) return 0;
        uint32_t value_len = offset - value_start;
        offset++;

        if (key_len == 0 || key_len >= sizeof(msg->headers[0].key) ||
            value_len >= sizeof(msg->headers[0].value) ||
            msg->header_count >= HYRX_MAX_HEADERS ||
            !hyrx_wasm_valid_utf8(blob + key_start, key_len) ||
            !hyrx_wasm_valid_utf8(blob + value_start, value_len)) return 0;

        char key[128];
        char value[256];
        memcpy(key, blob + key_start, key_len);
        key[key_len] = 0;
        memcpy(value, blob + value_start, value_len);
        value[value_len] = 0;
        for (uint32_t h = 0; h < msg->header_count; h++) {
            if (strcmp(msg->headers[h].key, key) == 0) return 0;
        }
        if (hyrx_message_set_header(msg, key, value) != 0) return 0;
    }
    return 1;
}

/// Publish with application-supplied message identity and string headers.
/// Header blob format is repeated UTF-8 key NUL value NUL pairs.
uint32_t hyrx_publish_with_envelope(
    const char *routing_key, const uint8_t *payload, uint32_t payload_len,
    const char *exchange_name, uint64_t message_id,
    const uint8_t *headers_blob, uint32_t headers_blob_len,
    const uint8_t *content_properties_blob, uint32_t content_properties_blob_len
) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!routing_key || !exchange_name || (payload_len && !payload) || (headers_blob_len && !headers_blob) ||
        (content_properties_blob_len && !content_properties_blob)) {
        hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT);
        return 0;
    }
    if (payload_len > HYRX_MAX_PAYLOAD_BYTES || headers_blob_len > HYRX_WASM_MAX_HEADER_BLOB_BYTES ||
        content_properties_blob_len > HYRX_WASM_MAX_CONTENT_PROPERTIES_BYTES) {
        hyrx_set_error(HYRX_WASM_ERROR_LIMIT_EXCEEDED);
        return 0;
    }
    if (strlen(routing_key) >= HYRX_MAX_ROUTING_KEY) { hyrx_set_error(HYRX_WASM_ERROR_LIMIT_EXCEEDED); return 0; }
    int ex_idx = hyrx_engine_find_exchange(g_engine, exchange_name);
    if (ex_idx < 0) { hyrx_set_error(HYRX_WASM_ERROR_NOT_FOUND); return 0; }
    char matched[HYRX_EXCHANGE_MAX_RESULTS][128];
    uint32_t matched_count = hyrx_exchange_match(g_engine->exchanges[ex_idx], routing_key, matched, HYRX_EXCHANGE_MAX_RESULTS);
    if (matched_count == 0xffffffffu) { hyrx_set_error(HYRX_WASM_ERROR_CAPACITY_EXCEEDED); return 0; }
    if (matched_count == 0) { hyrx_set_error(HYRX_WASM_ERROR_UNROUTABLE); return 0; }
    for (uint32_t i = 0; i < matched_count; i++) {
        int q_idx = hyrx_engine_find_queue(g_engine, matched[i]);
        if (q_idx < 0) { hyrx_set_error(HYRX_WASM_ERROR_NOT_FOUND); return 0; }
        if (hyrx_queue_total(g_engine->queues[q_idx]) >= g_engine->queues[q_idx]->capacity) {
            hyrx_set_error(HYRX_WASM_ERROR_CAPACITY_EXCEEDED);
            return 0;
        }
    }
    hyrx_message_t *msg = hyrx_message_create(routing_key, payload, payload_len);
    if (!msg) { hyrx_set_error(HYRX_WASM_ERROR_ALLOCATION_FAILED); return 0; }
    if (!hyrx_wasm_apply_metadata(msg, message_id, headers_blob, headers_blob_len)) {
        hyrx_message_destroy(msg);
        hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT);
        return 0;
    }
    if (hyrx_message_set_content_properties(msg, content_properties_blob, content_properties_blob_len) != 0) {
        hyrx_message_destroy(msg);
        hyrx_set_error(HYRX_WASM_ERROR_ALLOCATION_FAILED);
        return 0;
    }
    uint32_t result = hyrx_engine_publish(g_engine, msg, exchange_name);
    hyrx_message_destroy(msg);
    hyrx_set_error(result == matched_count ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_ALLOCATION_FAILED);
    return result;
}

/// Backward-compatible metadata publish; no content-property bytes.
uint32_t hyrx_publish_with_metadata(
    const char *routing_key, const uint8_t *payload, uint32_t payload_len,
    const char *exchange_name, uint64_t message_id,
    const uint8_t *headers_blob, uint32_t headers_blob_len
) {
    return hyrx_publish_with_envelope(routing_key, payload, payload_len, exchange_name,
        message_id, headers_blob, headers_blob_len, NULL, 0);
}

/// Publish directly to a queue with application-supplied identity, headers and content properties.
uint32_t hyrx_publish_to_queue_with_envelope(
    const char *routing_key, const uint8_t *payload, uint32_t payload_len,
    const char *queue_name, uint64_t message_id,
    const uint8_t *headers_blob, uint32_t headers_blob_len,
    const uint8_t *content_properties_blob, uint32_t content_properties_blob_len
) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!routing_key || !queue_name || (payload_len && !payload) || (headers_blob_len && !headers_blob) ||
        (content_properties_blob_len && !content_properties_blob)) {
        hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT);
        return 0;
    }
    if (payload_len > HYRX_MAX_PAYLOAD_BYTES || headers_blob_len > HYRX_WASM_MAX_HEADER_BLOB_BYTES ||
        content_properties_blob_len > HYRX_WASM_MAX_CONTENT_PROPERTIES_BYTES) {
        hyrx_set_error(HYRX_WASM_ERROR_LIMIT_EXCEEDED);
        return 0;
    }
    if (strlen(routing_key) >= HYRX_MAX_ROUTING_KEY) { hyrx_set_error(HYRX_WASM_ERROR_LIMIT_EXCEEDED); return 0; }
    int q_idx = hyrx_engine_find_queue(g_engine, queue_name);
    if (q_idx < 0) { hyrx_set_error(HYRX_WASM_ERROR_NOT_FOUND); return 0; }
    if (hyrx_queue_total(g_engine->queues[q_idx]) >= g_engine->queues[q_idx]->capacity) {
        hyrx_set_error(HYRX_WASM_ERROR_CAPACITY_EXCEEDED);
        return 0;
    }
    hyrx_message_t *msg = hyrx_message_create(routing_key, payload, payload_len);
    if (!msg) { hyrx_set_error(HYRX_WASM_ERROR_ALLOCATION_FAILED); return 0; }
    if (!hyrx_wasm_apply_metadata(msg, message_id, headers_blob, headers_blob_len)) {
        hyrx_message_destroy(msg);
        hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT);
        return 0;
    }
    if (hyrx_message_set_content_properties(msg, content_properties_blob, content_properties_blob_len) != 0) {
        hyrx_message_destroy(msg);
        hyrx_set_error(HYRX_WASM_ERROR_ALLOCATION_FAILED);
        return 0;
    }
    uint32_t result = hyrx_engine_publish_to_queue(g_engine, msg, queue_name);
    hyrx_message_destroy(msg);
    hyrx_set_error(result == 1 ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_ALLOCATION_FAILED);
    return result;
}

/// Atomically publish one message to an explicit set of queue destinations.
uint32_t hyrx_publish_to_queues_with_envelope(
    const char *routing_key, const uint8_t *payload, uint32_t payload_len,
    const char *const *queue_names, uint32_t queue_count, uint64_t message_id,
    const uint8_t *headers_blob, uint32_t headers_blob_len,
    const uint8_t *content_properties_blob, uint32_t content_properties_blob_len
) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!routing_key || !queue_names || queue_count == 0 ||
        (payload_len && !payload) || (headers_blob_len && !headers_blob) ||
        (content_properties_blob_len && !content_properties_blob)) {
        hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT);
        return 0;
    }
    if (queue_count > HYRX_ENGINE_MAX_QUEUES || payload_len > HYRX_MAX_PAYLOAD_BYTES ||
        headers_blob_len > HYRX_WASM_MAX_HEADER_BLOB_BYTES ||
        content_properties_blob_len > HYRX_WASM_MAX_CONTENT_PROPERTIES_BYTES) {
        hyrx_set_error(HYRX_WASM_ERROR_LIMIT_EXCEEDED);
        return 0;
    }
    if (strlen(routing_key) >= HYRX_MAX_ROUTING_KEY) {
        hyrx_set_error(HYRX_WASM_ERROR_LIMIT_EXCEEDED);
        return 0;
    }
    for (uint32_t i = 0; i < queue_count; i++) {
        if (!queue_names[i] || queue_names[i][0] == '\0') {
            hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT);
            return 0;
        }
        if (strlen(queue_names[i]) >= HYRX_ENGINE_MAX_NAME) {
            hyrx_set_error(HYRX_WASM_ERROR_LIMIT_EXCEEDED);
            return 0;
        }
        int q_idx = hyrx_engine_find_queue(g_engine, queue_names[i]);
        if (q_idx < 0) {
            hyrx_set_error(HYRX_WASM_ERROR_NOT_FOUND);
            return 0;
        }
        if (hyrx_queue_total(g_engine->queues[q_idx]) >= g_engine->queues[q_idx]->capacity) {
            hyrx_set_error(HYRX_WASM_ERROR_CAPACITY_EXCEEDED);
            return 0;
        }
    }
    hyrx_message_t *msg = hyrx_message_create(routing_key, payload, payload_len);
    if (!msg) { hyrx_set_error(HYRX_WASM_ERROR_ALLOCATION_FAILED); return 0; }
    if (!hyrx_wasm_apply_metadata(msg, message_id, headers_blob, headers_blob_len)) {
        hyrx_message_destroy(msg);
        hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT);
        return 0;
    }
    if (hyrx_message_set_content_properties(msg, content_properties_blob, content_properties_blob_len) != 0) {
        hyrx_message_destroy(msg);
        hyrx_set_error(HYRX_WASM_ERROR_ALLOCATION_FAILED);
        return 0;
    }
    uint32_t result = hyrx_engine_publish_to_queues(g_engine, msg, queue_names, queue_count);
    hyrx_message_destroy(msg);
    hyrx_set_error(result ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_ALLOCATION_FAILED);
    return result;
}

/// Backward-compatible metadata publish; no content-property bytes.
uint32_t hyrx_publish_to_queue_with_metadata(
    const char *routing_key, const uint8_t *payload, uint32_t payload_len,
    const char *queue_name, uint64_t message_id,
    const uint8_t *headers_blob, uint32_t headers_blob_len
) {
    return hyrx_publish_to_queue_with_envelope(routing_key, payload, payload_len, queue_name,
        message_id, headers_blob, headers_blob_len, NULL, 0);
}

/// Backward-compatible publish without optional metadata.
uint32_t hyrx_publish(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *exchange_name) {
    return hyrx_publish_with_metadata(routing_key, payload, payload_len, exchange_name, 0, NULL, 0);
}

/// Backward-compatible direct publish without optional metadata.
uint32_t hyrx_publish_to_queue(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *queue_name) {
    return hyrx_publish_to_queue_with_metadata(routing_key, payload, payload_len, queue_name, 0, NULL, 0);
}

/// Register a consumer. Returns consumer id.
uint64_t hyrx_consume(const char *queue_name) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!queue_name) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0; }
    if (hyrx_engine_find_queue(g_engine, queue_name) < 0) { hyrx_set_error(HYRX_WASM_ERROR_NOT_FOUND); return 0; }
    if (g_engine->consumer_count >= HYRX_ENGINE_MAX_CONSUMERS) { hyrx_set_error(HYRX_WASM_ERROR_CAPACITY_EXCEEDED); return 0; }
    if (g_engine->next_consumer_id == 0) { hyrx_set_error(HYRX_WASM_ERROR_IDENTIFIER_EXHAUSTED); return 0; }
    uint64_t id = hyrx_engine_consume(g_engine, queue_name);
    hyrx_set_error(id ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_ALLOCATION_FAILED);
    return id;
}

uint64_t hyrx_consume_with_prefetch(const char *queue_name, uint32_t prefetch) {
    // Preserve the ABI's lifecycle-first error precedence consistently with
    // every other engine-bound export, even when prefetch is also invalid.
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (prefetch == 0) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0; }
    if (prefetch > HYRX_QUEUE_MAX_MESSAGES) { hyrx_set_error(HYRX_WASM_ERROR_LIMIT_EXCEEDED); return 0; }
    uint64_t id = hyrx_consume(queue_name);
    if (id == 0) return 0;
    int c_idx = hyrx_engine_find_consumer(g_engine, id);
    if (c_idx < 0) {
        hyrx_engine_unregister_consumer(g_engine, id);
        hyrx_set_error(HYRX_WASM_ERROR_INTERNAL);
        return 0;
    }
    g_engine->consumers[c_idx].prefetch = prefetch;
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return id;
}

/// Deliver next message. Returns delivery tag, or 0 if none.
uint64_t hyrx_next_message(uint64_t consumer_id) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    int c_idx = hyrx_engine_find_consumer(g_engine, consumer_id);
    if (c_idx < 0) { hyrx_set_error(HYRX_WASM_ERROR_NOT_FOUND); return 0; }
    int q_idx = hyrx_engine_find_queue(g_engine, g_engine->consumers[c_idx].queue_name);
    if (q_idx < 0) { hyrx_set_error(HYRX_WASM_ERROR_INTERNAL); return 0; }
    if (g_engine->consumers[c_idx].outstanding >= g_engine->consumers[c_idx].prefetch) {
        hyrx_set_error(HYRX_WASM_ERROR_PREFETCH_LIMIT);
        return 0;
    }
    if (g_engine->queues[q_idx]->next_delivery_tag == 0) { hyrx_set_error(HYRX_WASM_ERROR_IDENTIFIER_EXHAUSTED); return 0; }
    if (hyrx_queue_depth(g_engine->queues[q_idx]) == 0) { hyrx_set_error(HYRX_WASM_ERROR_NO_MESSAGE); return 0; }
    uint64_t tag = hyrx_engine_next_message(g_engine, consumer_id);
    hyrx_set_error(tag ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_INTERNAL);
    return tag;
}

/// Return payload size, or UINT32_MAX when the delivery is invalid.
/// A size of zero is a valid empty message.
uint32_t hyrx_payload_size(uint64_t consumer_id, uint64_t delivery_tag) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0xffffffffu; }
    uint32_t payload_len = 0;
    const uint8_t *data = hyrx_engine_read_payload(g_engine, consumer_id, delivery_tag, &payload_len);
    if (!data) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_DELIVERY); return 0xffffffffu; }
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return payload_len;
}

/// Return a borrowed payload pointer and its length in one delivery lookup.
/// The pointer remains valid only until settlement, queue deletion or shutdown.
/// The trusted host must copy the bytes before acknowledging the delivery.
uint32_t hyrx_payload_ptr(uint64_t consumer_id, uint64_t delivery_tag, uint32_t *out_size) {
    if (!out_size) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0; }
    *out_size = 0;
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    uint32_t payload_len = 0;
    const uint8_t *data = hyrx_engine_read_payload(g_engine, consumer_id, delivery_tag, &payload_len);
    if (!data) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_DELIVERY); return 0; }
    *out_size = payload_len;
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return (uint32_t)(uintptr_t)data;
}

/// Read payload. Returns byte count written to out_buf, or 0.
uint32_t hyrx_read_payload(uint64_t consumer_id, uint64_t delivery_tag, uint8_t *out_buf, uint32_t buf_len) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    uint32_t payload_len = 0;
    const uint8_t *data = hyrx_engine_read_payload(g_engine, consumer_id, delivery_tag, &payload_len);
    if (!data) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_DELIVERY); return 0; }
    if (payload_len == 0) { hyrx_set_error(HYRX_WASM_ERROR_NONE); return 0; }
    if (!out_buf) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0; }
    if (buf_len < payload_len) { hyrx_set_error(HYRX_WASM_ERROR_BUFFER_TOO_SMALL); return 0; }
    memcpy(out_buf, data, payload_len);
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return payload_len;
}

/// Return message ID for a valid consumer-owned delivery (zero is a valid ID).
uint32_t hyrx_delivery_count(uint64_t consumer_id, uint64_t delivery_tag) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    const hyrx_message_t *message = hyrx_engine_get_delivery(g_engine, consumer_id, delivery_tag);
    if (!message) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_DELIVERY); return 0; }
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return message->delivery_count;
}
uint64_t hyrx_delivery_message_id(uint64_t consumer_id, uint64_t delivery_tag) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    const hyrx_message_t *message = hyrx_engine_get_delivery(g_engine, consumer_id, delivery_tag);
    if (!message) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_DELIVERY); return 0; }
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return message->message_id;
}

/// Return opaque AMQP content-property byte length, or UINT32_MAX for an invalid delivery.
uint32_t hyrx_delivery_content_properties_size(uint64_t consumer_id, uint64_t delivery_tag) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0xffffffffu; }
    const hyrx_message_t *message = hyrx_engine_get_delivery(g_engine, consumer_id, delivery_tag);
    if (!message) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_DELIVERY); return 0xffffffffu; }
    uint32_t size = hyrx_message_content_properties_size(message);
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return size;
}

/// Read opaque AMQP content-property bytes. Returns bytes written, or zero.
uint32_t hyrx_read_delivery_content_properties(
    uint64_t consumer_id, uint64_t delivery_tag, uint8_t *out_buf, uint32_t buf_len
) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    const hyrx_message_t *message = hyrx_engine_get_delivery(g_engine, consumer_id, delivery_tag);
    if (!message) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_DELIVERY); return 0; }
    uint32_t size = 0;
    const uint8_t *data = hyrx_message_content_properties(message, &size);
    if (size == 0) { hyrx_set_error(HYRX_WASM_ERROR_NONE); return 0; }
    if (!out_buf) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return size; }
    if (buf_len < size) { hyrx_set_error(HYRX_WASM_ERROR_BUFFER_TOO_SMALL); return size; }
    memcpy(out_buf, data, size);
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return size;
}

/// Return encoded header byte length, or UINT32_MAX for an invalid delivery.
uint32_t hyrx_delivery_headers_size(uint64_t consumer_id, uint64_t delivery_tag) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0xffffffffu; }
    const hyrx_message_t *message = hyrx_engine_get_delivery(g_engine, consumer_id, delivery_tag);
    if (!message) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_DELIVERY); return 0xffffffffu; }
    uint32_t total = 0;
    for (uint32_t i = 0; i < message->header_count; i++) {
        uint32_t key_len = (uint32_t)strlen(message->headers[i].key);
        uint32_t value_len = (uint32_t)strlen(message->headers[i].value);
        uint32_t addition = key_len + 1u + value_len + 1u;
        if (total > 0xffffffffu - addition) { hyrx_set_error(HYRX_WASM_ERROR_LIMIT_EXCEEDED); return 0xffffffffu; }
        total += addition;
    }
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return total;
}

/// Copy encoded key NUL value NUL pairs. Returns required/written size,
/// or UINT32_MAX for an invalid delivery. Insufficient capacity writes nothing.
uint32_t hyrx_read_delivery_headers(
    uint64_t consumer_id, uint64_t delivery_tag, uint8_t *out_buf, uint32_t buf_len
) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0xffffffffu; }
    const hyrx_message_t *message = hyrx_engine_get_delivery(g_engine, consumer_id, delivery_tag);
    if (!message) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_DELIVERY); return 0xffffffffu; }
    uint32_t required = hyrx_delivery_headers_size(consumer_id, delivery_tag);
    if (required == 0xffffffffu) return required;
    if (required > buf_len || (required > 0 && !out_buf)) { hyrx_set_error(HYRX_WASM_ERROR_BUFFER_TOO_SMALL); return required; }
    uint32_t offset = 0;
    for (uint32_t i = 0; i < message->header_count; i++) {
        uint32_t key_len = (uint32_t)strlen(message->headers[i].key);
        uint32_t value_len = (uint32_t)strlen(message->headers[i].value);
        memcpy(out_buf + offset, message->headers[i].key, key_len);
        offset += key_len;
        out_buf[offset++] = 0;
        memcpy(out_buf + offset, message->headers[i].value, value_len);
        offset += value_len;
        out_buf[offset++] = 0;
    }
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return offset;
}

/// Acknowledge a delivery.
int hyrx_acknowledge(uint64_t consumer_id, uint64_t delivery_tag) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    int result = hyrx_engine_acknowledge(g_engine, consumer_id, delivery_tag);
    hyrx_set_error(result ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_INVALID_DELIVERY);
    return result;
}

/// Reject a delivery (requeue).
int hyrx_reject(uint64_t consumer_id, uint64_t delivery_tag) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    int result = hyrx_engine_reject(g_engine, consumer_id, delivery_tag);
    hyrx_set_error(result ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_INVALID_DELIVERY);
    return result;
}

/// Discard a delivery without requeueing (AMQP reject/requeue=false).
int hyrx_discard(uint64_t consumer_id, uint64_t delivery_tag) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    int result = hyrx_engine_discard(g_engine, consumer_id, delivery_tag);
    hyrx_set_error(result ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_INVALID_DELIVERY);
    return result;
}

/// Unregister consumer.
int hyrx_unregister_consumer(uint64_t consumer_id) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    int result = hyrx_engine_unregister_consumer(g_engine, consumer_id);
    hyrx_set_error(result ? HYRX_WASM_ERROR_NONE : HYRX_WASM_ERROR_NOT_FOUND);
    return result;
}

/// Get stats. Returns 6 fields via pointers.
void hyrx_stats(
    uint64_t *published, uint64_t *delivered,
    uint64_t *acknowledged, uint64_t *rejected,
    uint32_t *queues, uint32_t *consumers
) {
    if (!published || !delivered || !acknowledged || !rejected || !queues || !consumers) {
        hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT);
        return;
    }
    if (!g_engine) {
        *published = *delivered = *acknowledged = *rejected = 0;
        *queues = *consumers = 0;
        hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED);
        return;
    }
    hyrx_engine_stats_t s = hyrx_engine_stats(g_engine);
    *published = s.messages_published;
    *delivered = s.messages_delivered;
    *acknowledged = s.messages_acknowledged;
    *rejected = s.messages_rejected;
    *queues = s.active_queues;
    *consumers = s.active_consumers;
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
}

/// Get queue depth.
uint32_t hyrx_get_queue_depth(const char *name) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    if (!name) { hyrx_set_error(HYRX_WASM_ERROR_INVALID_ARGUMENT); return 0; }
    int idx = hyrx_engine_find_queue(g_engine, name);
    if (idx < 0) { hyrx_set_error(HYRX_WASM_ERROR_NOT_FOUND); return 0; }
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return hyrx_queue_depth(g_engine->queues[idx]);
}

/// List queue names. Returns the required buffer size when out_buf is too small;
/// otherwise writes NUL-separated names plus a final NUL and returns bytes written.
uint32_t hyrx_list_queues(char *out_buf, uint32_t buf_len) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    uint32_t required = 1;
    for (uint32_t i = 0; i < g_engine->queue_count; i++) required += (uint32_t)strlen(g_engine->queues[i]->name) + 1;
    if (!out_buf || buf_len < required) { hyrx_set_error(HYRX_WASM_ERROR_BUFFER_TOO_SMALL); return required; }
    uint32_t pos = 0;
    for (uint32_t i = 0; i < g_engine->queue_count; i++) {
        uint32_t nlen = (uint32_t)strlen(g_engine->queues[i]->name);
        memcpy(out_buf + pos, g_engine->queues[i]->name, nlen);
        pos += nlen;
        out_buf[pos++] = 0;
    }
    out_buf[pos] = 0;
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return pos;
}

/// List exchange names.
uint32_t hyrx_list_exchanges(char *out_buf, uint32_t buf_len) {
    if (!g_engine) { hyrx_set_error(HYRX_WASM_ERROR_NOT_INITIALIZED); return 0; }
    uint32_t required = 1;
    for (uint32_t i = 0; i < g_engine->exchange_count; i++) required += (uint32_t)strlen(g_engine->exchanges[i]->name) + 1;
    if (!out_buf || buf_len < required) { hyrx_set_error(HYRX_WASM_ERROR_BUFFER_TOO_SMALL); return required; }
    uint32_t pos = 0;
    for (uint32_t i = 0; i < g_engine->exchange_count; i++) {
        uint32_t nlen = (uint32_t)strlen(g_engine->exchanges[i]->name);
        memcpy(out_buf + pos, g_engine->exchanges[i]->name, nlen);
        pos += nlen;
        out_buf[pos++] = 0;
    }
    out_buf[pos] = 0;
    hyrx_set_error(HYRX_WASM_ERROR_NONE);
    return pos;
}
