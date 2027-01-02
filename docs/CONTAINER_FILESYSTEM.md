# HyrxMQ container filesystem contract

**Status:** the persistence-disabled container profile is qualified. Persistent backends require a writable mounted data path and backend-specific recovery qualification.  
**Evidence:** [Kubernetes lifecycle qualification #77](https://github.com/zharia/HyrxMQ/actions/runs/53200557257).  
**Scope authority:** [Project Mandate](PROJECT_MANDATE.md).

## Runtime filesystem

The production-shaped Kubernetes manifest runs the broker as UID/GID 10001,
with privilege escalation disabled, all Linux capabilities dropped, the
runtime-default seccomp profile, and `readOnlyRootFilesystem: true`. The
listener passed the Kubernetes lifecycle qualification with this read-only
root filesystem contract.

With the default `HYRXMQ_STORAGE_MODE=disabled`, the broker requires no writable
runtime directory for queue, exchange, message, consumer, delivery or
acknowledgement state; that state is volatile. The broker also supports
`memory`, `file` and `rust-wal` modes. The `file` and `rust-wal` modes use
`HYRXMQ_STORAGE_PATH` and require a writable parent volume. The native
`file` backend expects a file path (for example `/var/lib/hyrxmq/broker.wal`);
`rust-wal` expects a directory path (for example `/var/lib/hyrxmq/wal`). The checked-in
Kubernetes profile keeps persistence disabled and does not attach a PVC; an
operator enabling a disk-backed mode must add and qualify the corresponding
volume mount. The pod security context uses `fsGroup: 10001` for writable
persistent-volume access.

## Read-only inputs

The process may read the following external inputs when configured:

- environment/configuration values supplied by the orchestrator;
- credential-file input when `HYRXMQ_USERS_FILE` is configured;
- TLS certificate, private-key and trust-bundle files when the corresponding
  TCP TLS or WSS path-mode settings are enabled.

The files and their parent directories must be readable/traversable by UID
10001. Private keys and credential material must not be copied into the image,
ConfigMap, command line, build context or repository. Mount secrets read-only.
The broker does not modify these files. Credential-file rotation is an
operator action; see [the operations runbook](OPERATIONS_RUNBOOK.md). TLS
certificate replacement requires process restart/redeploy.

## Logs and temporary storage

The broker emits structured logs to stdout/stderr. Collection, rotation and
retention belong to the container runtime, node logging agent or orchestrator.
The broker does not create or rotate log files.

No writable `/tmp`, home directory, cache, spool or scratch volume is required
by the default persistence-disabled listener. When a disk-backed mode is
selected, the configured broker-state path is the sole required writable
location; it must declare owner, permissions, capacity, cleanup and failure
semantics.

## Operational consequences

- A read-only root filesystem is the default and tested deployment posture.
- Configuration and secrets are injected as read-only inputs.
- Container logs are externalised through stdout/stderr.
- Pod replacement starts an empty broker in `disabled`/`memory` modes. In `file`/`rust-wal` modes, recovery depends on the matching persistent volume and backend-specific qualification.
- Filesystem capacity is not a broker message-capacity setting.
- No durable-storage guarantee applies in `disabled`/`memory` modes. File and Rust WAL sync/recovery semantics are backend-specific; see [Persistence](PERSISTENCE.md).

This document describes the current qualified image and listener. A future
artifact that writes files or changes its runtime UID/filesystem contract
requires a new security and lifecycle qualification.
