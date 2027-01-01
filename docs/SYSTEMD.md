# systemd Integration

HyrxMQ is a GNU/Linux/systemd-native product.

## Service requirements

The service should support:

- deterministic startup
- readiness signaling
- restart policy
- dedicated non-root user/group
- journal logging via stdout/stderr
- runtime directory for optional UDS sockets
- configuration validation before start
- safe credential reload where supported
- bounded process termination for the supported plaintext TCP serving path

Broker state is volatile and process-lifetime-bound. No data directory,
persistent volume, durable-state recovery or broker-state migration is part
of the service contract.

## Hardening

Evaluate and document:

- NoNewPrivileges
- ProtectSystem
- ProtectHome
- PrivateTmp
- RestrictAddressFamilies
- capability restrictions
- resource controls
- filesystem access
- device access

Do not enable a hardening control until it has been tested against all supported operations.

## Service acceptance

A release candidate must:

1. install the unit
2. start successfully
3. become ready
4. pass health checks
5. survive controlled restart and start with empty broker topology
6. stop cleanly within the declared timeout
7. emit useful journal output

## Shutdown semantics

`build/hyrxmq-listen` installs SIGTERM/SIGINT handlers. Mojo 1.0 has no
signal module and no module-level mutable globals, so the async-signal-safe
flag lives in `src/hyrxmq/shutdown_shim.c` (`volatile sig_atomic_t` written
by a `signal(2)` handler). The event-driven plaintext TCP/UDS serving loop
checks the flag on its approximately 100 ms poll cadence.

When shutdown is requested, the loop finishes the current bounded serving
dose, stops accepting new peers, closes every remaining connection, releases
its AMQP consumer/session state, then returns to the entry point, which stops
the listener and exits. This is bounded connection teardown; it does not drain
queued messages or preserve unacknowledged deliveries. Broker state is
volatile and is discarded at process exit.

The integration probe `scripts/interop/shutdown_probe.py` sends an AMQP
protocol header, leaves the connection active, sends SIGTERM and requires
both peer EOF and process exit within three seconds. The corresponding
`HYRXMQ-client-interop` workflow runs the probe against the built listener.

## TLS limitation

TLS currently uses a serial blocking read path because the event-driven reader
does not yet perform TLS-aware nonblocking reads. A TLS peer stalled part-way
through a read can therefore delay shutdown beyond the plaintext TCP bound.
The production profile must either exclude TLS from the first-release bounded
shutdown promise or close this gap before advertising the same guarantee for
TLS.

## Logging

The broker writes structured JSON events to stdout. systemd captures stdout
and stderr in journald; configure journal retention and size limits at the
host level. HyrxMQ does not create or rotate a broker log file.
