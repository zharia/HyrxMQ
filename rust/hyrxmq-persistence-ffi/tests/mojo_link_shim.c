#define _XOPEN_SOURCE 700

#include <ftw.h>
#include <fcntl.h>
#include <errno.h>
#include <stdint.h>
#include <stddef.h>
#include <sys/stat.h>
#include <stdlib.h>
#include <unistd.h>
#include <stdio.h>

static const char test_directory[] = "build/hyrxmq-mojo-direct";

static int remove_entry(const char *path, const struct stat *info, int type, struct FTW *walk) {
    (void)info;
    (void)type;
    (void)walk;
    return remove(path);
}

int hyrxmq_persistence_test_directory_prepare(void) {
    /* Remove a stale directory from an interrupted previous smoke run. */
    (void)nftw(test_directory, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
    return mkdir(test_directory, 0700);
}

int hyrxmq_persistence_test_cleanup(void) {
    return nftw(test_directory, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
}


static const char benchmark_directory[] = "build/hyrxmq-persistence-bench";

int hyrxmq_persistence_benchmark_prepare(void) {
    (void)nftw(benchmark_directory, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
    if (mkdir(benchmark_directory, 0700) != 0) return 1;
    for (int sample = 0; sample < 5; ++sample) {
        char native_directory[4096];
        char rust_directory[4096];
        int native_n = snprintf(
            native_directory,
            sizeof(native_directory),
            "%s/native-%d",
            benchmark_directory,
            sample
        );
        int rust_n = snprintf(
            rust_directory,
            sizeof(rust_directory),
            "%s/rust-%d",
            benchmark_directory,
            sample
        );
        if (native_n <= 0 || (size_t)native_n >= sizeof(native_directory)) return 1;
        if (rust_n <= 0 || (size_t)rust_n >= sizeof(rust_directory)) return 1;
        if (mkdir(native_directory, 0700) != 0) return 1;
        if (mkdir(rust_directory, 0700) != 0) return 1;
    }
    return 0;
}

int hyrxmq_persistence_benchmark_cleanup(void) {
    return nftw(benchmark_directory, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
}

int hyrxmq_persistence_benchmark_sync_native_parent(int sample) {
    if (sample < 0 || sample >= 5) return 1;
    char native_directory[4096];
    int n = snprintf(
        native_directory,
        sizeof(native_directory),
        "%s/native-%d",
        benchmark_directory,
        sample
    );
    if (n <= 0 || (size_t)n >= sizeof(native_directory)) return 1;
    int fd = open(native_directory, O_RDONLY | O_DIRECTORY);
    if (fd < 0) return 1;
    int status = fsync(fd);
    close(fd);
    return status == 0 ? 0 : 1;
}


static const char migration_directory[] = "build/hyrxmq-persistence-migration";
static const char migration_source_directory[] = "build/hyrxmq-persistence-migration-source";

int hyrxmq_persistence_migration_prepare(void) {
    (void)nftw(migration_directory, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
    (void)nftw(migration_source_directory, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
    if (mkdir(migration_directory, 0700) != 0) return 1;
    if (mkdir(migration_source_directory, 0700) != 0) return 1;
    char rust_directory[4096];
    int n = snprintf(
        rust_directory,
        sizeof(rust_directory),
        "%s/rust",
        migration_directory
    );
    if (n <= 0 || (size_t)n >= sizeof(rust_directory)) return 1;
    if (mkdir(rust_directory, 0700) != 0) return 1;
    for (int prefix = 1; prefix <= 7; ++prefix) {
        char prefix_directory[4096];
        int prefix_n = snprintf(
            prefix_directory,
            sizeof(prefix_directory),
            "%s/rust-prefix-%d",
            migration_directory,
            prefix
        );
        if (prefix_n <= 0 || (size_t)prefix_n >= sizeof(prefix_directory)) return 1;
        if (mkdir(prefix_directory, 0700) != 0) return 1;
    }
    return 0;
}

int hyrxmq_persistence_migration_cleanup(void) {
    int migration_status = nftw(migration_directory, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
    int source_status = nftw(migration_source_directory, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
    return migration_status == 0 && source_status == 0 ? 0 : 1;
}

int hyrxmq_persistence_migration_write_legacy(const uint8_t *data, size_t length) {
    char path[4096];
    int path_length = snprintf(
        path,
        sizeof(path),
        "%s/legacy.journal",
        migration_source_directory
    );
    if (path_length <= 0 || (size_t)path_length >= sizeof(path)) return 1;

    int fd = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd < 0) return 1;
    size_t offset = 0;
    while (offset < length) {
        ssize_t written = write(fd, data + offset, length - offset);
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0) {
            close(fd);
            return 1;
        }
        offset += (size_t)written;
    }
    int status = fsync(fd);
    close(fd);
    return status == 0 ? 0 : 1;
}
