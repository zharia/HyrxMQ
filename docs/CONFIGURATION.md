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


## AMQP heartbeat

HYRXMQ_HEARTBEAT_SECS overrides the AMQP heartbeat interval advertised by connection.tune and used for server-originated heartbeat scheduling. The value is an integer number of seconds; 0 disables heartbeat negotiation. A peer that negotiates a non-zero interval and sends no inbound traffic is closed after two negotiated intervals. This setting is read at startup and requires a broker restart to change.
