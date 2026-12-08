#ifndef HYRXMQ_PERSISTENCE_FFI_H
#define HYRXMQ_PERSISTENCE_FFI_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct HyrxWal HyrxWal;

enum {
    HYRX_WAL_OK = 0,
    HYRX_WAL_ERROR = 1,
    HYRX_WAL_INVALID_ARGUMENT = 2
};

/* Error text is thread-local and remains valid until the next FFI call. */
const char *hyrx_wal_last_error(void);

/* Open or resume a WAL. A zero segment limit selects the library default.
 * Handles are single-thread-owned: serialize calls to each handle. The
 * directory writer lock is acquired on first append, not on open; a second
 * handle may open but its append fails while another writer owns the WAL. */
int32_t hyrx_wal_open(
    const char *directory,
    uint64_t segment_limit_bytes,
    HyrxWal **out_handle
);

/* Append one opaque HyrxMQ journal frame; returns a zero-based ordinal. */
int32_t hyrx_wal_append(
    HyrxWal *handle,
    const uint8_t *bytes,
    size_t length,
    uint64_t *out_ordinal
);

/* Stable-storage barrier for all preceding appends. */
int32_t hyrx_wal_sync(HyrxWal *handle);

/* Replay and concatenate the valid payload prefix; return its first ordinal.
 * Pass out_first_ordinal to parse_journal(start_seq). For an empty WAL,
 * derive the next ordinal from the checkpoint state instead. */
int32_t hyrx_wal_replay(
    const HyrxWal *handle,
    uint8_t **out_bytes,
    size_t *out_length,
    uint64_t *out_first_ordinal
);

/* Replay payloads at or after minimum_ordinal. Earlier physical records are
 * still checksum-validated, but their payloads are filtered from the result.
 * If no payload survives, out_first_ordinal is minimum_ordinal. */
int32_t hyrx_wal_replay_from(
    const HyrxWal *handle,
    uint64_t minimum_ordinal,
    uint8_t **out_bytes,
    size_t *out_length,
    uint64_t *out_first_ordinal
);

/* Release memory returned by hyrx_wal_replay. */
void hyrx_wal_free_buffer(uint8_t *bytes, size_t length);

/* Close the handle; NULL is accepted. Closing the owner releases the writer
 * lock so a later handle can resume the same WAL directory. */
void hyrx_wal_close(HyrxWal *handle);

#ifdef __cplusplus
}
#endif

#endif
