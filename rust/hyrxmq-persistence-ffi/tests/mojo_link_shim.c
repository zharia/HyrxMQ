#define _XOPEN_SOURCE 700

#include "hyrxmq_persistence.h"

#include <dirent.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* Called from Mojo to prove the Rust static archive participates in the
 * Mojo executable's native link, rather than merely linking in a C binary. */
int hyrxmq_persistence_link_smoke(void) {
    char directory[] = "/tmp/hyrxmq-mojo-link-XXXXXX";
    if (!mkdtemp(directory)) return 1;

    HyrxWal *wal = NULL;
    int status = hyrx_wal_open(directory, 64, &wal);
    if (status == HYRX_WAL_OK) {
        status = hyrx_wal_sync(wal);
    }
    hyrx_wal_close(wal);

    DIR *dir = opendir(directory);
    if (dir) {
        struct dirent *entry;
        while ((entry = readdir(dir)) != NULL) {
            if (strcmp(entry->d_name, ".") == 0 || strcmp(entry->d_name, "..") == 0) continue;
            char child[4096];
            int n = snprintf(child, sizeof(child), "%s/%s", directory, entry->d_name);
            if (n > 0 && (size_t)n < sizeof(child)) unlink(child);
        }
        closedir(dir);
    }
    rmdir(directory);
    return status == HYRX_WAL_OK ? 0 : 1;
}
