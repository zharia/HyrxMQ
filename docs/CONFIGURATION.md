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

**Implemented:** the standalone listener binary exposes a validation-only
command. Run it before deployment with:

```sh
pixi run config-validate
# or, against an already-built listener:
build/hyrxmq-listen config validate
```

The command reads the optional versioned file named by
`HYRXMQ_CONFIG_FILE`. The file must contain exactly one
`config_version = 1` marker; duplicate, missing or unsupported version markers
are rejected. File values are the baseline and non-empty environment variables
override them. Credentials remain separately supplied through
`HYRXMQ_USERS` or `HYRXMQ_USERS_FILE`; they are never printed in the
validation summary.

Validation completes without installing signal handlers or binding a listener.
It rejects unknown keys, malformed or out-of-range values, contradictory
listener/security settings, unreadable certificate files, invalid persistence
combinations and invalid resource bounds. Persistence modes are `disabled`
(default), `memory`, `file` and `rust-wal`. `file` and `rust-wal` require a
storage path; `disabled` and `memory` ignore a dormant storage path so an
explicit volatile override can suppress a file-backed baseline. Checkpoint
cadence is valid only for `rust-wal`; Rust-WAL segment sizing is also
Rust-WAL-only. `file` rejects both Rust-WAL-only settings. Diagnostics identify the failing setting without
disclosing credential values.

The end-to-end acceptance probe passed in [fast CI #700](https://github.com/zharia/HyrxMQ/actions/runs/53191934523),
including file/environment precedence, malformed values, effective resource
limits and the AMQP frame minimum. Expired client/server certificate rejection
and live-listener port precedence also passed in
[fast CI #706](https://github.com/zharia/HyrxMQ/actions/runs/53192893430):
the versioned file overrides a positional port, while explicit
`HYRXMQ_PORT` overrides both. A false-positive-prone auxiliary port check was removed; the refined harness
passed in [fast CI #707](https://github.com/zharia/HyrxMQ/actions/runs/53193330768).

## Version 1 file schema and environment overrides

A configuration file is UTF-8 text with one `key = value` entry per line.
Blank lines and lines beginning with `#` are ignored. Exactly one
`config_version = 1` marker is required. Unknown keys, empty values and
invalid types are rejected. Repeated ordinary keys are applied in source
order (last value wins); the version marker itself may occur only once.

The following table lists the supported scalar and listener keys. Values in
the file are defaults for that process; a non-empty environment variable in
the third column takes precedence. The Kubernetes ConfigMap overrides the
built-in 512 MiB default with 256 MiB for in-flight publish reassembly, leaving
some cgroup headroom; this is not a measured production memory envelope.

| Version 1 key | Default | Environment override | Notes |
|---|---:|---|---|
| `listen_host` | `0.0.0.0` | `HYRXMQ_HOST` | Listener bind address |
| `port` | `5672` | `HYRXMQ_PORT` | TCP port; standalone development fallback is 5673 |
| `node_name` | `hyrxmq@localhost` | `HYRXMQ_NODE_NAME` | Broker node identity |
| `vhost` | `/` | `HYRXMQ_VHOST` | Default virtual host |
| `max_connections` | `1024` | `HYRXMQ_MAX_CONNECTIONS` | Must be positive |
| `frame_max` | `131072` | `HYRXMQ_FRAME_MAX` | Must be at least the AMQP minimum, 4096 bytes |
| `heartbeat_secs` | `60` | `HYRXMQ_HEARTBEAT_SECS` | Non-negative; zero disables negotiation |
| `default_queue_capacity` | `1024` | `HYRXMQ_DEFAULT_QUEUE_CAPACITY` | Must be positive |
| `max_message_size` | `134217728` | `HYRXMQ_MAX_MESSAGE_SIZE` | Must be positive |
| `max_queues` | `65535` | `HYRXMQ_MAX_QUEUES` | Must be positive |
| `max_exchanges` | `65535` | `HYRXMQ_MAX_EXCHANGES` | Must be positive |
| `max_channels_per_connection` | `65535` | `HYRXMQ_MAX_CHANNELS_PER_CONNECTION` | Must be positive |
| `idle_timeout_secs` | `300` | `HYRXMQ_IDLE_TIMEOUT_SECS` | Non-negative |
| `max_memory_bytes` | `536870912` | `HYRXMQ_MAX_MEMORY_BYTES` | Aggregate in-flight publish-reassembly admission budget; not total RSS or queued-message memory |
| `max_unacked` | `1000` | `HYRXMQ_MAX_UNACKED` | Must be positive |
| `max_auth_failures_per_minute` | `60` | `HYRXMQ_MAX_AUTH_FAILURES_PER_MINUTE` | Must be positive |
| `tls_enabled` | `false` | `HYRXMQ_TLS_ENABLED` | `true/false` or `1/0` |
| `tls_cert_path` | empty | `HYRXMQ_TLS_CERT` | Required when TCP TLS is enabled |
| `tls_key_path` | empty | `HYRXMQ_TLS_KEY` | Required when TCP TLS is enabled |
| `tls_verify_peer` | `true` | `HYRXMQ_TLS_VERIFY_PEER` | True requires client certificates (mTLS) |
| `tls_allow_self_signed` | `false` | `HYRXMQ_TLS_ALLOW_SELF_SIGNED` | Adds the configured server certificate as a trust anchor |
| `tls_ca_path` | empty | `HYRXMQ_TLS_CA_PATH` | Client-certificate trust bundle |
| `wss_listen` | `0` | `HYRXMQ_WSS_LISTEN` | Zero disables the WSS tier |
| `wss_tls_mode` | `none` | `HYRXMQ_WSS_TLS_MODE` | `none`, `injected` or `path` |
| `wss_tls_path` | empty | `HYRXMQ_WSS_TLS_PATH` | Certificate-chain PEM path for path mode |
| `wss_tls_key_path` | empty | `HYRXMQ_WSS_TLS_KEY` | Private-key path for path mode |
| `wss_tls_cert_pem` | empty | `HYRXMQ_WSS_TLS_CERT_PEM` | In-memory PEM for injected mode |
| `wss_tls_key_pem` | empty | `HYRXMQ_WSS_TLS_KEY_PEM` | In-memory PEM for injected mode |
| `wss_origin_allowlist` | empty | `HYRXMQ_WSS_ORIGIN` | Comma-separated origin allowlist; empty means allow-all |
| `admin_http_port` | `0` | `HYRXMQ_ADMIN_HTTP` | Non-zero is rejected by the single-tier serving binary |

Credentials are deliberately excluded from the versioned file. Supply them
through `HYRXMQ_USERS` or `HYRXMQ_USERS_FILE`. `HYRXMQ_LOG_LEVEL` and
`HYRXMQ_REQUIRE_EXPLICIT_AUTH` are environment-only controls.

Persistence is configured with `storage_mode`, `storage_path` and
`storage_checkpoint_records` in the versioned file, or with environment
variables `HYRXMQ_STORAGE_MODE`, `HYRXMQ_STORAGE_PATH` and
`HYRXMQ_CHECKPOINT_RECORDS`. Environment values override file values.
`HYRXMQ_WAL_SEGMENT_BYTES` controls Rust WAL segment size (default 64 MiB).
The default is `disabled`; set `file` or `rust-wal` only with a path. The pre-bind `storage.mode.selected` event and the subsequent
`listener.started` event both report `storage_mode`, `journal_enabled` and
`persistence_enabled`. `disabled` reports `false/false`; `memory` reports
`true/false`; `file` and `rust-wal` report `true/true`. Here
`journal_enabled` means a journal implementation is attached (including an
in-memory journal), while `persistence_enabled` means broker state is backed
by a disk-persistent backend.

All configuration values are read at process startup. A changed config file
or environment value requires a broker restart/redeploy. The sole supported
in-process configuration reload is SIGHUP for `HYRXMQ_USERS_FILE`; it does
not revoke existing sessions or reload TLS certificates.

## Example

```ini
# HyrxMQ configuration schema
config_version = 1
listen_host = 0.0.0.0
port = 5672
node_name = hyrxmq@broker01
max_connections = 256
frame_max = 131072
heartbeat_secs = 30
default_queue_capacity = 1024
max_message_size = 16777216
max_queues = 4096
max_exchanges = 1024
max_channels_per_connection = 256
idle_timeout_secs = 300
max_memory_bytes = 402653184
max_unacked = 1000
max_auth_failures_per_minute = 60
tls_enabled = true
tls_cert_path = /run/secrets/tls/server-chain.pem
tls_key_path = /run/secrets/tls/server-key.pem
tls_verify_peer = false
```

Keep credentials in a separately permissioned secret file or secret manager.
The `max_memory_bytes` value limits the sum of declared body sizes in active
inbound publish reassembly. It does not measure or cap queued messages, all
broker allocations, the Mojo runtime, allocator metadata, TLS buffers, stacks
or process RSS. Production limits must be derived from measured workload and
cgroup headroom, not copied unchanged.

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


## Persistence configuration

| Mode | Behaviour | Required settings |
|---|---|---|
| `disabled` (default) | No journal is attached; broker state is volatile and lost on process exit. | No storage path is accessed; dormant file/WAL settings are ignored. |
| `memory` | In-process journal; no restart durability. | No filesystem path is accessed. |
| `file` | Native Mojo file-backed journal with recovery. | `HYRXMQ_STORAGE_PATH`. |
| `rust-wal` | Rust WAL adapter with checkpoint/recovery support. | `HYRXMQ_STORAGE_PATH`; optional `HYRXMQ_WAL_SEGMENT_BYTES` and `HYRXMQ_CHECKPOINT_RECORDS`. |

Example volatile deployment: `HYRXMQ_STORAGE_MODE=disabled`.
Example native file persistence: `HYRXMQ_STORAGE_MODE=file HYRXMQ_STORAGE_PATH=/var/lib/hyrxmq/broker.wal`.
Example Rust WAL: `HYRXMQ_STORAGE_MODE=rust-wal HYRXMQ_STORAGE_PATH=/var/lib/hyrxmq/wal` (directory).

The effective mode is emitted before binding in `storage.mode.selected`, then repeated in `listener.started`; fields distinguish `journal_enabled` from durable `persistence_enabled`. A successful configuration validation reports `storage_mode` without exposing secrets.


**Path shape:** the native `file` backend treats `storage_path` as a single journal file (for example `/var/lib/hyrxmq/broker.wal`). The `rust-wal` backend treats it as a WAL directory (for example `/var/lib/hyrxmq/wal`). Mount the parent data directory, not the file itself.
