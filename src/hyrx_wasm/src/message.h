/// Hyrx WASM — Message: envelope + payload.
///
/// Mirrors src/hyrx/core/message.mojo.

#ifndef HYRX_MESSAGE_H
#define HYRX_MESSAGE_H

#include "buffer.h"

#define HYRX_MAX_HEADERS 16
#define HYRX_MAX_ROUTING_KEY 256
#define HYRX_MAX_PAYLOAD_BYTES (16u * 1024u * 1024u)

typedef struct {
    char key[128];
    char value[256];
} hyrx_header_t;

typedef struct {
    char routing_key[HYRX_MAX_ROUTING_KEY];
    hyrx_buffer_t *payload;
    hyrx_buffer_t *content_properties; // opaque AMQP Basic content-header bytes
    hyrx_header_t headers[HYRX_MAX_HEADERS];
    uint32_t header_count;
    uint64_t message_id;
    uint32_t delivery_count;
} hyrx_message_t;

/// Create a message with routing key and payload bytes.
static inline hyrx_message_t *hyrx_message_create(
    const char *routing_key,
    const uint8_t *payload_data,
    uint32_t payload_len
) {
    if (!routing_key || strlen(routing_key) >= HYRX_MAX_ROUTING_KEY) return NULL;
    if (payload_len > HYRX_MAX_PAYLOAD_BYTES || (payload_len > 0 && !payload_data)) return NULL;

    hyrx_message_t *msg = (hyrx_message_t *)calloc(1, sizeof(hyrx_message_t));
    if (!msg) return NULL;

    strncpy(msg->routing_key, routing_key, HYRX_MAX_ROUTING_KEY - 1);
    msg->payload = hyrx_buffer_create(payload_len);
    if (!msg->payload) { free(msg); return NULL; }
    if (payload_len > 0 && hyrx_buffer_fill(msg->payload, payload_data, payload_len) != payload_len) {
        hyrx_buffer_destroy(msg->payload);
        free(msg);
        return NULL;
    }
    msg->content_properties = NULL;
    msg->header_count = 0;
    msg->delivery_count = 0;
    return msg;
}

/// Clone the complete message envelope and payload for independent routing.
static inline hyrx_message_t *hyrx_message_clone(const hyrx_message_t *source) {
    if (!source || !source->payload) return NULL;
    hyrx_message_t *copy = hyrx_message_create(
        source->routing_key, source->payload->data, source->payload->size
    );
    if (!copy) return NULL;
    copy->header_count = source->header_count;
    memcpy(copy->headers, source->headers, sizeof(source->headers));
    if (source->content_properties && source->content_properties->size > 0) {
        copy->content_properties = hyrx_buffer_create(source->content_properties->size);
        if (!copy->content_properties ||
            hyrx_buffer_fill(copy->content_properties, source->content_properties->data,
                source->content_properties->size) != source->content_properties->size) {
            if (copy->content_properties) hyrx_buffer_destroy(copy->content_properties);
            if (copy->payload) hyrx_buffer_destroy(copy->payload);
            free(copy);
            return NULL;
        }
    }
    copy->message_id = source->message_id;
    copy->delivery_count = 0;
    return copy;
}

/// Destroy a message.
static inline void hyrx_message_destroy(hyrx_message_t *msg) {
    if (!msg) return;
    if (msg->payload) hyrx_buffer_destroy(msg->payload);
    if (msg->content_properties) hyrx_buffer_destroy(msg->content_properties);
    free(msg);
}

/// Replace the opaque AMQP content-property bytes. Returns 0 on success.
static inline int hyrx_message_set_content_properties(
    hyrx_message_t *msg, const uint8_t *data, uint32_t length
) {
    if (!msg || (length > 0 && !data)) return -1;
    hyrx_buffer_t *replacement = NULL;
    if (length > 0) {
        replacement = hyrx_buffer_create(length);
        if (!replacement) return -1;
        if (hyrx_buffer_fill(replacement, data, length) != length) {
            hyrx_buffer_destroy(replacement);
            return -1;
        }
    }
    if (msg->content_properties) hyrx_buffer_destroy(msg->content_properties);
    msg->content_properties = replacement;
    return 0;
}

/// Get opaque AMQP content-property bytes.
static inline const uint8_t *hyrx_message_content_properties(
    const hyrx_message_t *msg, uint32_t *out_len
) {
    if (!out_len) return NULL;
    if (!msg || !msg->content_properties) { *out_len = 0; return NULL; }
    *out_len = msg->content_properties->size;
    return msg->content_properties->data;
}

/// Get opaque AMQP content-property byte length.
static inline uint32_t hyrx_message_content_properties_size(const hyrx_message_t *msg) {
    return (msg && msg->content_properties) ? msg->content_properties->size : 0;
}

/// Get routing key.
static inline const char *hyrx_message_routing_key(const hyrx_message_t *msg) {
    return msg ? msg->routing_key : "";
}

/// Get payload bytes.
static inline const uint8_t *hyrx_message_payload(const hyrx_message_t *msg, uint32_t *out_len) {
    if (!out_len) return NULL;
    if (!msg || !msg->payload) { *out_len = 0; return NULL; }
    *out_len = msg->payload->size;
    return msg->payload->data;
}

/// Get payload size (no copy).
static inline uint32_t hyrx_message_payload_size(const hyrx_message_t *msg) {
    return (msg && msg->payload) ? msg->payload->size : 0;
}

/// Set a header. Returns 0 on success.
static inline int hyrx_message_set_header(hyrx_message_t *msg, const char *key, const char *value) {
    if (!msg || !key || !value || msg->header_count >= HYRX_MAX_HEADERS) return -1;
    if (strlen(key) >= sizeof(msg->headers[0].key) ||
        strlen(value) >= sizeof(msg->headers[0].value)) return -1;
    hyrx_header_t *h = &msg->headers[msg->header_count++];
    size_t key_len = strlen(key);
    size_t value_len = strlen(value);
    memcpy(h->key, key, key_len + 1u);
    memcpy(h->value, value, value_len + 1u);
    return 0;
}

/// Get a header value. Returns NULL if not found.
static inline const char *hyrx_message_get_header(const hyrx_message_t *msg, const char *key) {
    if (!msg || !key) return NULL;
    for (uint32_t i = 0; i < msg->header_count; i++) {
        if (strcmp(msg->headers[i].key, key) == 0) {
            return msg->headers[i].value;
        }
    }
    return NULL;
}

#endif // HYRX_MESSAGE_H
