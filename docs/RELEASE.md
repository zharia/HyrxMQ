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

## Volatile state contract

- [ ] Verify queues, messages, consumers and delivery state are in-memory only
- [ ] Verify restart begins with empty broker state
- [ ] Verify no release gate assumes persistence, disk storage or recovery

Persistence, durability, WALs, backup/restore and persistent volumes are explicitly outside product scope.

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
