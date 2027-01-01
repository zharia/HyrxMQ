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
- performance
- observability
- management
- systemd integration where applicable

## Validation

**Release requirement, not an assertion of current CLI availability:** the
target operator experience is:

```text
hyrxmq config validate
```

Do not document this command as implemented until the binary exposes it and
automated tests prove it. Until then, identify the actual startup validation
path and ensure invalid configuration prevents the service from becoming
ready.

The production release gate requires a deterministic, automated configuration
validation step that can run before deployment and at startup. It must reject
unknown or invalid values, contradictory listener/security settings,
unreadable credential and certificate files, unsupported storage-mode settings
and invalid resource bounds. HyrxMQ supports volatile in-memory broker state only;
`HYRXMQ_STORAGE_MODE` values other than `disabled` and `HYRXMQ_STORAGE_PATH`
are rejected before listener startup. Validation errors must identify the setting
without disclosing secret values.

## Hot reload

Only support hot reload for settings whose semantics can be changed safely.

Document restart-required settings explicitly.


## TCP TLS

TLS is disabled by default. Set `tls_enabled` (or `HYRXMQ_TLS_ENABLED=true`) and provide `tls_cert_path` / `tls_key_path` (or `HYRXMQ_TLS_CERT` / `HYRXMQ_TLS_KEY`) to enable the TCP TLS listener.

`tls_verify_peer` defaults to true and means **mutual TLS** on this server: every connecting client must present a certificate that OpenSSL validates against `tls_ca_path` (PEM CA bundle; environment override `HYRXMQ_TLS_CA_PATH`). To use ordinary TLS without client certificates, explicitly set `tls_verify_peer=false` (or `HYRXMQ_TLS_VERIFY_PEER=false`). Clients remain responsible for validating the broker's server certificate.

`tls_allow_self_signed=true` (or `HYRXMQ_TLS_ALLOW_SELF_SIGNED=true`) adds the configured broker certificate as an explicit additional trust anchor for client certificates. It does not bypass OpenSSL chain validation or trust arbitrary self-signed certificates. If a separate CA bundle is configured, both trust sources are loaded.

TLS policy or certificate-loading errors abort startup. The listener never silently falls back to plaintext after TLS was requested.

## Authentication credentials

The broker accepts SASL PLAIN credentials from either `HYRXMQ_USERS` or
`HYRXMQ_USERS_FILE`.

- `HYRXMQ_USERS`: inline comma-separated entries in the existing
  `username:password[:vhost[:configure,write,read]]` format.
- `HYRXMQ_USERS_FILE`: optional path to a UTF-8 text file. When set, it takes
  precedence over `HYRXMQ_USERS`. Use one user entry per line; blank lines
  and full-line comments beginning with `#` are ignored. The entry fields and
  authorization semantics are identical to the inline form.

Credential-file permissions should restrict access to the broker service
account (for example, mode `0600`). Replace the file atomically (write a
temporary file in the same filesystem, set ownership and permissions, then
rename it over the configured path) before requesting reload.

Send `SIGHUP` to reload the configured file without restarting the broker.
The signal handler only sets a flag; the serving loop reads and parses an
independent candidate table before replacing the active table. A failed read
or parse leaves the active table unchanged. The live rotation probe passed in
[CI run #48134638600](https://github.com/zharia/HyrxMQ/actions/runs/48134638600).
Reload diagnostics do not print credential values. Existing authenticated connections remain open; only subsequent
authentication attempts use the replacement table. If `HYRXMQ_USERS_FILE`
is not configured, `SIGHUP` does not change credentials.

Credential reload does not revoke established sessions or reload TLS
certificates. Inline `HYRXMQ_USERS` remains startup-only.

## Production authentication policy

`HYRXMQ_REQUIRE_EXPLICIT_AUTH` accepts `true|false|1|0` and defaults to
`false` for development/test binaries. The production container and
Kubernetes qualification profile set it to `true`.

When enabled, startup requires a non-empty `HYRXMQ_USERS` or
`HYRXMQ_USERS_FILE` source and rejects the built-in `admin/password`
development credential. The credential-file source takes precedence when
configured. A missing source or the built-in credential aborts startup before
the listener binds.

The checked-in Kubernetes credential is only a local qualification value.
Production deployments must inject a strong, unique credential from a Secret
or external secret manager; do not commit it to the repository. This guard
does not replace TLS: SASL PLAIN credentials must still travel only over a
protected network path.

## AMQP heartbeat

HYRXMQ_HEARTBEAT_SECS overrides the AMQP heartbeat interval advertised by connection.tune and used for server-originated heartbeat scheduling. The value is an integer number of seconds; 0 disables heartbeat negotiation. A peer that negotiates a non-zero interval and sends no inbound traffic is closed after two negotiated intervals. This setting is read at startup and requires a broker restart to change.
