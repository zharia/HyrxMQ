/*
 * M1.2 crash-injection shim (Linux CI only).
 *
 * Interposes fsync(2) and pread(2) for one exact WAL path. It writes a marker
 * and SIGSTOPs the broker at a deterministic point so the harness can SIGKILL
 * it. This tests process-crash boundaries, not loss of the host page cache.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <unistd.h>

static volatile sig_atomic_t fsync_paused = 0;
static volatile sig_atomic_t pread_paused = 0;
static unsigned long long pread_bytes = 0;
static unsigned long long pwrite_successes = 0;

static int is_target_wal(int fd) {
    const char *target = getenv("HYRXMQ_TEST_WAL_PATH");
    if (!target || !*target) return 0;
    char proc[64];
    char actual[PATH_MAX + 1];
    snprintf(proc, sizeof(proc), "/proc/self/fd/%d", fd);
    ssize_t n = readlink(proc, actual, PATH_MAX);
    if (n < 0) return 0;
    actual[n] = '\0';
    return strcmp(actual, target) == 0;
}

static void mark_and_stop(const char *phase) {
    const char *marker = getenv("HYRXMQ_TEST_MARKER");
    if (marker && *marker) {
        int fd = open(marker, O_CREAT | O_WRONLY | O_TRUNC, 0600);
        if (fd >= 0) {
            (void)write(fd, phase, strlen(phase));
            (void)write(fd, "\n", 1);
            (void)close(fd);
        }
    }
    (void)kill(getpid(), SIGSTOP);
}

int fsync(int fd) {
    const char *phase = getenv("HYRXMQ_TEST_FSYNC_PHASE");
    if (!fsync_paused && phase && is_target_wal(fd) &&
        strcmp(phase, "before") == 0) {
        fsync_paused = 1;
        mark_and_stop("fsync-before-syscall");
    }

    int rc = (int)syscall(SYS_fsync, fd);

    if (!fsync_paused && phase && is_target_wal(fd) &&
        strcmp(phase, "after") == 0) {
        fsync_paused = 1;
        mark_and_stop("fsync-after-syscall");
    }
    return rc;
}

ssize_t pread(int fd, void *buf, size_t count, off_t offset) {
    ssize_t rc = (ssize_t)syscall(SYS_pread64, fd, buf, count, offset);
    const char *target_bytes = getenv("HYRXMQ_TEST_PREAD_AFTER_BYTES");
    if (!pread_paused && target_bytes && is_target_wal(fd) && rc > 0) {
        pread_bytes += (unsigned long long)rc;
        unsigned long long threshold = strtoull(target_bytes, NULL, 10);
        if (pread_bytes >= threshold) {
            pread_paused = 1;
            mark_and_stop("pread-during-journal-recovery");
        }
    }
    return rc;
}

/* Deterministic mid-run filesystem error for M1.3. Fail WAL pwrite calls
 * after the configured number of successful writes, returning EROFS. */
ssize_t pwrite(int fd, const void *buf, size_t count, off_t offset) {
    if (is_target_wal(fd)) {
        const char *fail_after = getenv("HYRXMQ_TEST_PWRITE_FAIL_AFTER");
        if (fail_after && *fail_after) {
            unsigned long long threshold = strtoull(fail_after, NULL, 10);
            if (pwrite_successes >= threshold) {
                errno = EROFS;
                return -1;
            }
        }
    }

    ssize_t rc = (ssize_t)syscall(SYS_pwrite64, fd, buf, count, offset);
    if (is_target_wal(fd) && rc > 0) {
        pwrite_successes++;
    }
    return rc;
}
