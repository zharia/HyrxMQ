/*
 * Linux-only syscall interposer for checkpoint process-crash tests.
 * Counts only operations belonging to the dedicated fixture directory.
 * SIGSTOP lets the shell harness SIGKILL the writer at pre/post boundaries.
 * This is process-crash testing, not a power-loss guarantee.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <unistd.h>

static unsigned long fsync_count, rename_count, unlink_count;
static int paused;

static int fixture_path(const char *path) {
    return path && strstr(path, "checkpoint-process-crash") != NULL;
}

static int fixture_fd(int fd) {
    char proc[64], actual[PATH_MAX + 1];
    snprintf(proc, sizeof(proc), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(proc, actual, PATH_MAX);
    if (n < 0) return 0;
    actual[n] = '\0';
    return fixture_path(actual);
}

static void pause_at(const char *operation, unsigned long count, const char *when) {
    if (paused) return;
    const char *wanted_op = getenv("HYRX_CKP_CRASH_OP");
    const char *wanted_at = getenv("HYRX_CKP_CRASH_AT");
    const char *wanted_when = getenv("HYRX_CKP_CRASH_WHEN");
    if (!wanted_op || !wanted_at || !wanted_when) return;
    if (strcmp(wanted_op, operation) || strtoul(wanted_at, NULL, 10) != count ||
        strcmp(wanted_when, when)) return;

    paused = 1;
    const char *marker = getenv("HYRX_CKP_CRASH_MARKER");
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

int fsync(int fd) {
    int target = fixture_fd(fd);
    if (target) pause_at("fsync", ++fsync_count, "before");
    int rc = (int)syscall(SYS_fsync, fd);
    if (target) pause_at("fsync", fsync_count, "after");
    return rc;
}

int rename(const char *old_path, const char *new_path) {
    int target = fixture_path(old_path) || fixture_path(new_path);
    if (target) pause_at("rename", ++rename_count, "before");
#ifdef SYS_renameat2
    int rc = (int)syscall(SYS_renameat2, AT_FDCWD, old_path, AT_FDCWD, new_path, 0);
#else
    int rc = (int)syscall(SYS_renameat, AT_FDCWD, old_path, AT_FDCWD, new_path);
#endif
    if (target) pause_at("rename", rename_count, "after");
    return rc;
}

int unlink(const char *path) {
    int target = fixture_path(path);
    if (target) pause_at("unlink", ++unlink_count, "before");
    int rc = (int)syscall(SYS_unlinkat, AT_FDCWD, path, 0);
    if (target) pause_at("unlink", unlink_count, "after");
    return rc;
}
