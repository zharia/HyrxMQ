# Configuration

## Principles

- explicit
- typed
- validated before startup
- safe defaults
- versioned
- deterministic

## Configuration domains

- listeners
- transports
- AMQP
- TLS
- authentication
- authorization
- vhosts
- resource limits
- persistence
- performance
- observability
- management
- systemd integration where applicable

## Validation

Provide:

```text
hyrxmq config validate
```

Invalid configuration must fail before the service enters ready state.

## Hot reload

Only support hot reload for settings whose semantics can be changed safely.

Document restart-required settings explicitly.


## Storage mode safety

`HYRXMQ_STORAGE_MODE` accepts only `disabled`, `memory`, `file`, or `rust-wal`. An unrecognised value is a startup error; it must never silently fall back to the non-persistent disabled mode. The default remains `disabled` when the variable is absent.
