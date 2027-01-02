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

**Exact-head qualification:** Hyrx fast CI #31 passed 5/5 jobs (105 steps),
Hyrx qualification #31 passed 7/7 jobs (60 steps), and four-client
interoperability #31 passed 35/35 steps. These receipts qualify the current
source revision for the covered CI scope; they do not approve a production
workload envelope, target-host storage profile or release artefact.

- [x] Expose explicit `disabled` (default), `memory`, `file` and `rust-wal` modes.
- [x] Keep `disabled` and `memory` volatile; make file and Rust WAL persistence opt-in.
- [x] Journal durable queue topology and persistent messages in the disk-backed modes; preserve AMQP transient/durable distinctions.
- [x] Qualify native-file SIGKILL recovery, Rust WAL restart/checkpoint recovery, checkpoint EIO, WAL fsync EIO, EACCES and EROFS containment (Hyrx qualification #26).
- [x] Assert `storage.mode.selected` and `listener.started` report the correct `storage_mode`, `journal_enabled` and `persistence_enabled` for `disabled`, `memory`, `file` and `rust-wal`; malformed dormant WAL settings are ignored in volatile modes and rejected for native file mode (fast CI #31 and interop #31).
- [ ] Qualify production persistent-volume capacity/latency/permissions and recovery objectives on the selected storage class. Broker-managed backup/restore is not implemented; provide and validate an operator snapshot/restore procedure before claiming backup/restore objectives.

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
