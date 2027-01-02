/* Deterministic ENOSPC injection for writes to a selected persistence path.
 * The trigger file is created by the harness only after durable topology setup,
 * so broker startup and the initial queue declaration are not affected.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

static int target_fd(int fd) {
    const char *prefix = getenv("HYRX_ENOSPC_PATH_PREFIX");
    if (!prefix || !*prefix) return 0;
    char proc[64], actual[PATH_MAX + 1];
    int n = snprintf(proc, sizeof(proc), "/proc/self/fd/%d", fd);
    if (n <= 0 || (size_t)n >= sizeof(proc)) return 0;
    long length = syscall(SYS_readlink, proc, actual, PATH_MAX);
    if (length < 0) return 0;
    actual[length] = '\0';
    size_t prefix_len = strlen(prefix);
    return strncmp(actual, prefix, prefix_len) == 0;
}

static int inject_enospc(int fd) {
    const char *trigger = getenv("HYRX_ENOSPC_TRIGGER");
    if (!trigger || !*trigger) return 0;
    if (syscall(SYS_access, trigger, F_OK) != 0) return 0;
    return target_fd(fd);
}

ssize_t write(int fd, const void *buffer, size_t count) {
    if (inject_enospc(fd)) {
        errno = ENOSPC;
        return -1;
    }
    return (ssize_t)syscall(SYS_write, fd, buffer, count);
}

ssize_t writev(int fd, const struct iovec *iov, int iovcnt) {
    if (inject_enospc(fd)) {
        errno = ENOSPC;
        return -1;
    }
    return (ssize_t)syscall(SYS_writev, fd, iov, iovcnt);
}

ssize_t pwrite(int fd, const void *buffer, size_t count, off_t offset) {
    if (inject_enospc(fd)) {
        errno = ENOSPC;
        return -1;
    }
    return (ssize_t)syscall(SYS_pwrite64, fd, buffer, count, offset);
}

ssize_t pwrite64(int fd, const void *buffer, size_t count, off64_t offset) {
    if (inject_enospc(fd)) {
        errno = ENOSPC;
        return -1;
    }
    return (ssize_t)syscall(SYS_pwrite64, fd, buffer, count, offset);
}
