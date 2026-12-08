/* One-shot EIO injection at the Rust WAL segment durability boundary. */
#define _GNU_SOURCE
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

static int injected;

static int is_wal_segment(int fd) {
    char proc[64], actual[PATH_MAX + 1];
    snprintf(proc, sizeof(proc), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(proc, actual, PATH_MAX);
    if (n < 0) return 0;
    actual[n] = '\0';
    return strstr(actual, "/wal/") != NULL && strstr(actual, ".log") != NULL;
}

int fsync(int fd) {
    if (!injected && is_wal_segment(fd)) {
        injected = 1;
        errno = EIO;
        return -1;
    }
    return (int)syscall(SYS_fsync, fd);
}

int fdatasync(int fd) {
    if (!injected && is_wal_segment(fd)) {
        injected = 1;
        errno = EIO;
        return -1;
    }
    return (int)syscall(SYS_fdatasync, fd);
}
