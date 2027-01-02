# Release Checklist

## Source

- [ ] clean build
- [ ] CI green
- [ ] no unexplained warnings
- [ ] dependency audit complete

## Core

- [ ] core unit suite
- [ ] ownership/lifetime suite
- [ ] concurrency suite
- [ ] resource exhaustion suite

## Protocol

- [ ] AMQP conformance
- [ ] negative protocol tests
- [ ] real-client interoperability
- [ ] RabbitMQ differential tests

## Broker storage and durability contract

- [x] Expose explicit `disabled` (default), `memory`, `file` and `rust-wal` modes.
- [x] Keep `disabled` and `memory` volatile; make file and Rust WAL persistence opt-in.
- [x] Journal durable queue topology and persistent messages in the disk-backed modes; preserve AMQP transient/durable distinctions.
- [x] Qualify native-file SIGKILL recovery, Rust WAL restart/checkpoint recovery, checkpoint EIO, WAL fsync EIO, EACCES and EROFS containment (Hyrx qualification #26).
- [x] Assert `storage.mode.selected` and `listener.started` report the correct `storage_mode`, `journal_enabled` and `persistence_enabled` for `disabled`, `memory`, `file` and `rust-wal`; malformed dormant WAL settings are ignored in volatile modes and rejected for native file mode (fast CI #31 and interop #31).
- [ ] Qualify production persistent-volume capacity/permissions, backup/restore procedures and recovery objectives separately from broker restart recovery.

The default deployment remains persistence-disabled. Operators enabling `file` or
`rust-wal` must mount a writable volume at the configured storage path and
select the backend explicitly. The native file backend expects a journal file
path; Rust WAL expects a directory. Persistence does not imply clustering,
replication, backup/restore automation or cross-node failover.

## Security

- [ ] TLS
- [ ] authentication
- [ ] authorization
- [ ] fuzzing
- [ ] hostile input

## Operations

- [ ] systemd install
- [ ] startup
- [ ] readiness
- [ ] graceful shutdown
- [ ] restart
- [ ] health
- [ ] metrics
- [ ] logs
- [ ] management API
- [ ] CLI
- [ ] UI

## Performance

- [ ] direct-core benchmarks
- [ ] local transport benchmarks
- [ ] network benchmarks
- [ ] AMQP benchmarks
- [ ] in-memory throughput, latency and resource benchmarks
- [ ] RabbitMQ comparison
- [ ] tail latency
- [ ] resource consumption

## Documentation

- [ ] README
- [ ] architecture
- [ ] requirements
- [ ] compatibility matrix
- [ ] configuration
- [ ] deployment
- [ ] migration (only for in-scope protocol/configuration compatibility; broker-state migration is excluded)
- [ ] release notes
