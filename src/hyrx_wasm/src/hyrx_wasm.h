/// HyrxWASM — public raw C/WASM ABI.
/// Authoritative declarations for the exported functions in hyrx_wasm.c.
/// This is a raw WASM ABI, not a WASI command-line interface or Component Model artifact.

#ifndef HYRX_WASM_H
#define HYRX_WASM_H
#include "freestanding.h"
#define HYRX_WASM_ABI_VERSION 0x00010007u
typedef enum {
    HYRX_WASM_ERROR_NONE = 0,
    HYRX_WASM_ERROR_NOT_INITIALIZED = 1,
    HYRX_WASM_ERROR_INVALID_ARGUMENT = 2,
    HYRX_WASM_ERROR_NOT_FOUND = 3,
    HYRX_WASM_ERROR_ALREADY_EXISTS = 4,
    HYRX_WASM_ERROR_CAPACITY_EXCEEDED = 5,
    HYRX_WASM_ERROR_ALLOCATION_FAILED = 6,
    HYRX_WASM_ERROR_UNROUTABLE = 7,
    HYRX_WASM_ERROR_INVALID_DELIVERY = 8,
    HYRX_WASM_ERROR_UNSUPPORTED = 9,
    HYRX_WASM_ERROR_LIMIT_EXCEEDED = 10,
    HYRX_WASM_ERROR_NO_MESSAGE = 11,
    HYRX_WASM_ERROR_PREFETCH_LIMIT = 12,
    HYRX_WASM_ERROR_BUFFER_TOO_SMALL = 13,
    HYRX_WASM_ERROR_IDENTIFIER_EXHAUSTED = 14,
    HYRX_WASM_ERROR_INTERNAL = 15
} hyrx_wasm_error_t;
#ifdef __cplusplus
extern "C" {
#endif
uint32_t hyrx_abi_version(void);
uint32_t hyrx_last_error(void);
void hyrx_clear_error(void);
void *hyrx_alloc(uint32_t size);
void hyrx_free(void *ptr);
int hyrx_init(uint32_t queue_capacity);
void hyrx_shutdown(void);
int hyrx_declare_exchange(const char *name, int type);
int hyrx_declare_queue(const char *name);
int hyrx_bind_queue(const char *queue_name, const char *exchange_name, const char *routing_key);
int hyrx_unbind_queue(const char *queue_name, const char *exchange_name, const char *routing_key);
uint32_t hyrx_purge_queue(const char *name);
int hyrx_delete_queue(const char *name);
int hyrx_delete_exchange(const char *name);
int hyrx_has_queue(const char *name);
int hyrx_has_exchange(const char *name);
uint32_t hyrx_publish(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *exchange_name);
uint32_t hyrx_publish_to_queue(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *queue_name);
uint32_t hyrx_publish_with_metadata(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *exchange_name, uint64_t message_id, const uint8_t *headers_blob, uint32_t headers_blob_len);
uint32_t hyrx_publish_with_envelope(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *exchange_name, uint64_t message_id, const uint8_t *headers_blob, uint32_t headers_blob_len, const uint8_t *content_properties_blob, uint32_t content_properties_blob_len);
uint32_t hyrx_publish_to_queue_with_metadata(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *queue_name, uint64_t message_id, const uint8_t *headers_blob, uint32_t headers_blob_len);
uint32_t hyrx_publish_to_queue_with_envelope(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *queue_name, uint64_t message_id, const uint8_t *headers_blob, uint32_t headers_blob_len, const uint8_t *content_properties_blob, uint32_t content_properties_blob_len);
uint32_t hyrx_publish_to_queues_with_envelope(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *const *queue_names, uint32_t queue_count, uint64_t message_id, const uint8_t *headers_blob, uint32_t headers_blob_len, const uint8_t *content_properties_blob, uint32_t content_properties_blob_len);
uint64_t hyrx_consume(const char *queue_name);
uint64_t hyrx_consume_with_prefetch(const char *queue_name, uint32_t prefetch);
uint64_t hyrx_next_message(uint64_t consumer_id);
uint32_t hyrx_payload_size(uint64_t consumer_id, uint64_t delivery_tag);
uint32_t hyrx_payload_ptr(uint64_t consumer_id, uint64_t delivery_tag, uint32_t *out_size);
uint32_t hyrx_read_payload(uint64_t consumer_id, uint64_t delivery_tag, uint8_t *out_buf, uint32_t buf_len);
uint64_t hyrx_delivery_message_id(uint64_t consumer_id, uint64_t delivery_tag);
uint32_t hyrx_delivery_count(uint64_t consumer_id, uint64_t delivery_tag);
uint32_t hyrx_delivery_headers_size(uint64_t consumer_id, uint64_t delivery_tag);
uint32_t hyrx_delivery_content_properties_size(uint64_t consumer_id, uint64_t delivery_tag);
uint32_t hyrx_read_delivery_content_properties(uint64_t consumer_id, uint64_t delivery_tag, uint8_t *out_buf, uint32_t buf_len);
uint32_t hyrx_read_delivery_headers(uint64_t consumer_id, uint64_t delivery_tag, uint8_t *out_buf, uint32_t buf_len);
int hyrx_acknowledge(uint64_t consumer_id, uint64_t delivery_tag);
int hyrx_reject(uint64_t consumer_id, uint64_t delivery_tag);
int hyrx_discard(uint64_t consumer_id, uint64_t delivery_tag);
int hyrx_unregister_consumer(uint64_t consumer_id);
void hyrx_stats(uint64_t *published, uint64_t *delivered, uint64_t *acknowledged, uint64_t *rejected, uint32_t *queues, uint32_t *consumers);
uint32_t hyrx_get_queue_depth(const char *name);
uint32_t hyrx_list_queues(char *out_buf, uint32_t buf_len);
uint32_t hyrx_list_exchanges(char *out_buf, uint32_t buf_len);
#ifdef __cplusplus
}
#endif
#endif // HYRX_WASM_H
