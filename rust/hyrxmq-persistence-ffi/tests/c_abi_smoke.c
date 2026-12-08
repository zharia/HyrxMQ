#define _XOPEN_SOURCE 700

#include "hyrxmq_persistence.h"

#include <dirent.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

static int fail(const char *operation, HyrxWal *wal) {
    const char *detail = hyrx_wal_last_error();
    fprintf(stderr, "%s failed: %s\n", operation, detail ? detail : "(no detail)");
    hyrx_wal_close(wal);
    return 1;
}

static void remove_tree_contents(const char *path) {
    DIR *directory = opendir(path);
    if (!directory) return;
    struct dirent *entry;
    while ((entry = readdir(directory)) != NULL) {
        if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) continue;
        char child[4096];
        int n = snprintf(child, sizeof(child), "%s/%s", path, entry->d_name);
        if (n <= 0 || (size_t)n >= sizeof(child)) continue;
        unlink(child);
    }
    closedir(directory);
}

int main(void) {
    char directory[] = "/tmp/hyrxmq-persistence-ffi-XXXXXX";
    if (!mkdtemp(directory)) {
        perror("mkdtemp");
        return 1;
    }

    HyrxWal *wal = NULL;
    if (hyrx_wal_open(directory, 64, &wal) != HYRX_WAL_OK) return fail("open", wal);

    const uint8_t frame_a[] = {0x00, 0x00, 0x00, 0x02, 0x00, 0x06, 0xAA, 0xBB, 0x12, 0x34, 0x56, 0x78};
    const uint8_t frame_b[] = {0x00, 0x00, 0x00, 0x02, 0x00, 0x07, 0xCC, 0xDD, 0x87, 0x65, 0x43, 0x21};
    uint64_t ordinal_a = UINT64_MAX;
    uint64_t ordinal_b = UINT64_MAX;

    if (hyrx_wal_append(wal, frame_a, sizeof(frame_a), &ordinal_a) != HYRX_WAL_OK) return fail("append A", wal);
    if (hyrx_wal_append(wal, frame_b, sizeof(frame_b), &ordinal_b) != HYRX_WAL_OK) return fail("append B", wal);
    if (ordinal_a != 0 || ordinal_b != 1) {
        fprintf(stderr, "unexpected ordinals: %llu, %llu\n",
                (unsigned long long)ordinal_a, (unsigned long long)ordinal_b);
        hyrx_wal_close(wal);
        return 1;
    }
    if (hyrx_wal_sync(wal) != HYRX_WAL_OK) return fail("sync", wal);

    uint8_t *replayed = NULL;
    size_t replayed_length = 0;
    uint64_t first_ordinal = UINT64_MAX;
    if (hyrx_wal_replay(wal, &replayed, &replayed_length, &first_ordinal) != HYRX_WAL_OK) {
        return fail("replay", wal);
    }

    const size_t expected_length = sizeof(frame_a) + sizeof(frame_b);
    const int valid = first_ordinal == 0 && replayed_length == expected_length &&
        memcmp(replayed, frame_a, sizeof(frame_a)) == 0 &&
        memcmp(replayed + sizeof(frame_a), frame_b, sizeof(frame_b)) == 0;

    hyrx_wal_free_buffer(replayed, replayed_length);
    hyrx_wal_close(wal);
    remove_tree_contents(directory);
    rmdir(directory);

    if (!valid) {
        fprintf(stderr, "C ABI replay did not preserve the appended byte stream\n");
        return 1;
    }

    puts("C ABI smoke test passed");
    return 0;
}
