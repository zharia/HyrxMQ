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


## TCP TLS

TLS is disabled by default. Set `tls_enabled` (or `HYRXMQ_TLS_ENABLED=true`) and provide `tls_cert_path` / `tls_key_path` (or `HYRXMQ_TLS_CERT` / `HYRXMQ_TLS_KEY`) to enable the TCP TLS listener.

`tls_verify_peer` defaults to true and means **mutual TLS** on this server: every connecting client must present a certificate that OpenSSL validates against `tls_ca_path` (PEM CA bundle; environment override `HYRXMQ_TLS_CA_PATH`). To use ordinary TLS without client certificates, explicitly set `tls_verify_peer=false` (or `HYRXMQ_TLS_VERIFY_PEER=false`). Clients remain responsible for validating the broker's server certificate.

`tls_allow_self_signed=true` (or `HYRXMQ_TLS_ALLOW_SELF_SIGNED=true`) adds the configured broker certificate as an explicit additional trust anchor for client certificates. It does not bypass OpenSSL chain validation or trust arbitrary self-signed certificates. If a separate CA bundle is configured, both trust sources are loaded.

TLS policy or certificate-loading errors abort startup. The listener never silently falls back to plaintext after TLS was requested.

## AMQP heartbeat

HYRXMQ_HEARTBEAT_SECS overrides the AMQP heartbeat interval advertised by connection.tune and used for server-originated heartbeat scheduling. The value is an integer number of seconds; 0 disables heartbeat negotiation. A peer that negotiates a non-zero interval and sends no inbound traffic is closed after two negotiated intervals. This setting is read at startup and requires a broker restart to change.
