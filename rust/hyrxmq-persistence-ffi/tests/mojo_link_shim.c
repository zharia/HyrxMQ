#define _XOPEN_SOURCE 700

#include <ftw.h>
#include <sys/stat.h>
#include <stdlib.h>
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
