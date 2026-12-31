/// HyrxWASM — public raw C/WASM ABI.
/// Authoritative declarations for the exported functions in hyrx_wasm.c.
/// This is a raw WASM ABI, not a WASI command-line interface or Component Model artifact.

#ifndef HYRX_WASM_H
#define HYRX_WASM_H
#include "freestanding.h"
#define HYRX_WASM_ABI_VERSION 0x00010000u
#ifdef __cplusplus
extern "C" {
#endif
uint32_t hyrx_abi_version(void);
void *hyrx_alloc(uint32_t size);
void hyrx_free(void *ptr);
int hyrx_init(uint32_t queue_capacity);
void hyrx_shutdown(void);
int hyrx_declare_exchange(const char *name, int type);
int hyrx_declare_queue(const char *name);
int hyrx_bind_queue(const char *queue_name, const char *exchange_name, const char *routing_key);
int hyrx_unbind_queue(const char *queue_name, const char *exchange_name, const char *routing_key);
int hyrx_delete_queue(const char *name);
int hyrx_delete_exchange(const char *name);
int hyrx_has_queue(const char *name);
int hyrx_has_exchange(const char *name);
uint32_t hyrx_publish(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *exchange_name);
uint32_t hyrx_publish_to_queue(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *queue_name);
uint32_t hyrx_publish_with_metadata(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *exchange_name, uint64_t message_id, const uint8_t *headers_blob, uint32_t headers_blob_len);
uint32_t hyrx_publish_to_queue_with_metadata(const char *routing_key, const uint8_t *payload, uint32_t payload_len, const char *queue_name, uint64_t message_id, const uint8_t *headers_blob, uint32_t headers_blob_len);
uint64_t hyrx_consume(const char *queue_name);
uint64_t hyrx_next_message(uint64_t consumer_id);
uint32_t hyrx_payload_size(uint64_t consumer_id, uint64_t delivery_tag);
uint32_t hyrx_read_payload(uint64_t consumer_id, uint64_t delivery_tag, uint8_t *out_buf, uint32_t buf_len);
uint64_t hyrx_delivery_message_id(uint64_t consumer_id, uint64_t delivery_tag);
uint32_t hyrx_delivery_headers_size(uint64_t consumer_id, uint64_t delivery_tag);
uint32_t hyrx_read_delivery_headers(uint64_t consumer_id, uint64_t delivery_tag, uint8_t *out_buf, uint32_t buf_len);
int hyrx_acknowledge(uint64_t consumer_id, uint64_t delivery_tag);
int hyrx_reject(uint64_t consumer_id, uint64_t delivery_tag);
int hyrx_unregister_consumer(uint64_t consumer_id);
void hyrx_stats(uint64_t *published, uint64_t *delivered, uint64_t *acknowledged, uint64_t *rejected, uint32_t *queues, uint32_t *consumers);
uint32_t hyrx_get_queue_depth(const char *name);
uint32_t hyrx_list_queues(char *out_buf, uint32_t buf_len);
uint32_t hyrx_list_exchanges(char *out_buf, uint32_t buf_len);
#ifdef __cplusplus
}
#endif
#endif // HYRX_WASM_H
