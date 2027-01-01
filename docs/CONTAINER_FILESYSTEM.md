# HyrxMQ container filesystem contract

**Status:** implemented and qualified for the current single-replica container profile.  
**Evidence:** [Kubernetes lifecycle qualification #77](https://github.com/zharia/HyrxMQ/actions/runs/53200557257).  
**Scope authority:** [Project Mandate](PROJECT_MANDATE.md).

## Runtime filesystem

The production-shaped Kubernetes manifest runs the broker as UID/GID 10001,
with privilege escalation disabled, all Linux capabilities dropped, the
runtime-default seccomp profile, and `readOnlyRootFilesystem: true`. The
listener passed the Kubernetes lifecycle qualification with this read-only
root filesystem contract.

The broker requires no writable runtime directory for queue, exchange,
message, consumer, delivery or acknowledgement state. Those structures exist
only in process memory. There is no broker-state directory, journal, WAL,
checkpoint, spill file, database, fsync contract or persistent-volume
requirement. Do not attach a PVC for broker state.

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
by the qualified listener runtime. Do not add one speculatively. If a future
feature introduces a filesystem write, it must declare the path, owner,
permissions, capacity bound, cleanup behaviour and failure semantics, and
must not silently become broker-state persistence.

## Operational consequences

- A read-only root filesystem is the default and tested deployment posture.
- Configuration and secrets are injected as read-only inputs.
- Container logs are externalised through stdout/stderr.
- Pod replacement starts an empty broker; no broker data is restored.
- Filesystem capacity is not a broker message-capacity setting.
- No filesystem sync or durability guarantee is made.

This document describes the current qualified image and listener. A future
artifact that writes files or changes its runtime UID/filesystem contract
requires a new security and lifecycle qualification.
