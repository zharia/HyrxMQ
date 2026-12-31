#include "hyrx_wasm.h"
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#define FUZZ_MAX_HEADER_BLOB (16u * (128u + 1u + 256u + 1u))

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    if (size > FUZZ_MAX_HEADER_BLOB + 16u) return 0;
    uint64_t message_id = 0;
    uint32_t blob_length = size > 8u ? (uint32_t)(size - 8u) : 0u;
    const uint8_t *blob = blob_length ? data + 8u : NULL;
    if (size >= 8u) memcpy(&message_id, data, sizeof(message_id));
    if (!hyrx_init(1)) __builtin_trap();
    if (!hyrx_declare_queue("metadata-fuzz")) __builtin_trap();

    uint32_t published = hyrx_publish_to_queue_with_metadata(
        "fuzz.metadata", NULL, 0, "metadata-fuzz",
        message_id, blob, blob_length
    );
    uint32_t error = hyrx_last_error();

    if (published == 1u) {
        if (error != HYRX_WASM_ERROR_NONE) __builtin_trap();
        uint64_t consumer = hyrx_consume("metadata-fuzz");
        if (!consumer) __builtin_trap();
        uint64_t tag = hyrx_next_message(consumer);
        if (!tag) __builtin_trap();
        if (hyrx_delivery_message_id(consumer, tag) != message_id) __builtin_trap();

        uint32_t encoded_length = hyrx_delivery_headers_size(consumer, tag);
        if (encoded_length != blob_length || encoded_length > FUZZ_MAX_HEADER_BLOB) __builtin_trap();
        uint8_t round_trip[FUZZ_MAX_HEADER_BLOB];
        memset(round_trip, 0xa5, sizeof(round_trip));
        if (encoded_length) {
            uint32_t copied = hyrx_read_delivery_headers(
                consumer, tag, round_trip, encoded_length
            );
            if (copied != encoded_length || memcmp(round_trip, blob, encoded_length) != 0) {
                __builtin_trap();
            }
        } else if (hyrx_read_delivery_headers(consumer, tag, round_trip, 0) != 0u) {
            __builtin_trap();
        }
        if (!hyrx_acknowledge(consumer, tag)) __builtin_trap();
    } else {
        if (published != 0u) __builtin_trap();
        if (error != HYRX_WASM_ERROR_INVALID_ARGUMENT &&
            error != HYRX_WASM_ERROR_LIMIT_EXCEEDED) __builtin_trap();
        if (hyrx_get_queue_depth("metadata-fuzz") != 0u) __builtin_trap();
        /* A rejected envelope must not poison the ABI instance. */
        if (hyrx_publish_to_queue_with_metadata(
                "recovery", NULL, 0, "metadata-fuzz", 0, NULL, 0
            ) != 1u) __builtin_trap();
    }

    hyrx_shutdown();
    return 0;
}
