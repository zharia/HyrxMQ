#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

static int target_directory(int fd) {
    const char *target = getenv("HYRX_DIRSYNC_TARGET");
    if (!target || !*target) return 0;
    char proc[64], actual[PATH_MAX + 1];
    int n = snprintf(proc, sizeof(proc), "/proc/self/fd/%d", fd);
    if (n <= 0 || (size_t)n >= sizeof(proc)) return 0;
    long length = syscall(SYS_readlink, proc, actual, PATH_MAX);
    if (length < 0) return 0;
    actual[length] = '\0';
    return strcmp(actual, target) == 0;
}

int fsync(int fd) {
    const char *trigger = getenv("HYRX_DIRSYNC_TRIGGER");
    const char *fired = getenv("HYRX_DIRSYNC_FIRED");
    if (trigger && fired && target_directory(fd)
        && syscall(SYS_access, trigger, F_OK) == 0) {
        // Consume the trigger atomically before returning the injected error.
        if (syscall(SYS_renameat, AT_FDCWD, trigger, AT_FDCWD, fired) == 0) {
            errno = EIO;
            return -1;
        }
    }
    return (int)syscall(SYS_fsync, fd);
}
