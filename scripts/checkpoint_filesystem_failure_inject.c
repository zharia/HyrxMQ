/* One-shot EIO injection for the Router checkpoint temp-file fsync. */
#define _GNU_SOURCE
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>
static int injected;
int fsync(int fd) {
    char proc[64], actual[PATH_MAX + 1];
    snprintf(proc, sizeof(proc), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(proc, actual, PATH_MAX);
    if (n >= 0) {
        actual[n] = '\0';
        if (!injected && strstr(actual, "hyrxmq-state.checkpoint.") != NULL && strstr(actual, ".tmp") != NULL) {
            injected = 1;
            errno = EIO;
            return -1;
        }
    }
    return (int)syscall(SYS_fsync, fd);
}
