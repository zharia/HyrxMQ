/*
 * Linux-only interposer for WAL prefix-reclamation process-crash tests.
 * Pauses around each targeted WAL-segment unlink or the directory fsync that
 * follows it. SIGSTOP is orchestrated into SIGKILL by the shell harness.
 * This is process-crash testing, not a power-loss simulation.
 */
#define _GNU_SOURCE
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <unistd.h>

static unsigned long unlink_count, dirsync_count;
static int pending_dir_sync, paused;

static void pause_at(const char *operation, unsigned long count, const char *when) {
    if (paused) return;
    const char *wanted_op = getenv("HYRX_RECLAIM_CRASH_OP");
    const char *wanted_at = getenv("HYRX_RECLAIM_CRASH_AT");
    const char *wanted_when = getenv("HYRX_RECLAIM_CRASH_WHEN");
    if (!wanted_op || !wanted_at || !wanted_when) return;
    if (strcmp(wanted_op, operation) || strtoul(wanted_at, NULL, 10) != count ||
        strcmp(wanted_when, when)) return;

    paused = 1;
    const char *marker = getenv("HYRX_RECLAIM_CRASH_MARKER");
    if (marker && *marker) {
        int out = (int)syscall(SYS_openat, AT_FDCWD, marker,
                               O_CREAT | O_WRONLY | O_TRUNC, 0600);
        if (out >= 0) {
            (void)syscall(SYS_write, out, operation, strlen(operation));
            (void)syscall(SYS_write, out, "\n", 1);
            (void)syscall(SYS_close, out);
        }
    }
    (void)syscall(SYS_kill, getpid(), SIGSTOP);
}

static int resolve_at_path(int dirfd, const char *path, char *out, size_t cap) {
    if (path[0] == '/') {
        return snprintf(out, cap, "%s", path) < (int)cap;
    }
    char base[PATH_MAX + 1];
    ssize_t n;
    if (dirfd == AT_FDCWD) {
        if (!getcwd(base, sizeof(base))) return 0;
    } else {
        char proc[64];
        snprintf(proc, sizeof(proc), "/proc/self/fd/%d", dirfd);
        n = readlink(proc, base, PATH_MAX);
        if (n < 0) return 0;
        base[n] = '\0';
    }
    return snprintf(out, cap, "%s/%s", base, path) < (int)cap;
}

static int target_segment(int dirfd, const char *path) {
    char resolved[PATH_MAX + 1];
    if (!resolve_at_path(dirfd, path, resolved, sizeof(resolved))) return 0;
    return strstr(resolved, "checkpoint-reclaim-crash-fixture/wal/wal_") != NULL;
}

static int target_wal_directory(int fd) {
    char proc[64], actual[PATH_MAX + 1];
    snprintf(proc, sizeof(proc), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(proc, actual, PATH_MAX);
    if (n < 0) return 0;
    actual[n] = '\0';
    size_t len = strlen(actual);
    return len >= 3 && strcmp(actual + len - 3, "/wal") == 0 &&
           strstr(actual, "checkpoint-reclaim-crash-fixture") != NULL;
}

int unlinkat(int dirfd, const char *path, int flags) {
    int target = target_segment(dirfd, path);
    if (target) pause_at("unlink", ++unlink_count, "before");
    int rc = (int)syscall(SYS_unlinkat, dirfd, path, flags);
    if (target && rc == 0) {
        pending_dir_sync = 1;
        pause_at("unlink", unlink_count, "after");
    }
    return rc;
}

int fsync(int fd) {
    if (pending_dir_sync && target_wal_directory(fd)) {
        unsigned long current = ++dirsync_count;
        pause_at("dirsync", current, "before");
        int rc = (int)syscall(SYS_fsync, fd);
        pending_dir_sync = 0;
        pause_at("dirsync", current, "after");
        return rc;
    }
    return (int)syscall(SYS_fsync, fd);
}
