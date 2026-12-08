#define _XOPEN_SOURCE 700

#include <ftw.h>
#include <stdlib.h>
#include <stdio.h>
#include <unistd.h>

static char test_directory[] = "/tmp/hyrxmq-mojo-direct-XXXXXX";

const char *hyrxmq_persistence_test_directory(void) {
    return mkdtemp(test_directory);
}

static int remove_entry(const char *path, const struct stat *info, int type, struct FTW *walk) {
    (void)info;
    (void)type;
    (void)walk;
    return remove(path);
}

int hyrxmq_persistence_test_cleanup(void) {
    return nftw(test_directory, remove_entry, 16, FTW_DEPTH | FTW_PHYS);
}
