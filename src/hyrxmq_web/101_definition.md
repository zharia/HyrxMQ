# Application: hyrxmq-web

## Purpose

`hyrxmq-web` is the browser-based management and observability surface for
HyrxMQ. The Mojo HTTP service embeds a real `HyrxMQBroker`, starts the AMQP
listener, and serves the built React dashboard. The dashboard reads live broker
health, queue, exchange, counter and buffer-pool state from the same process.

## Implemented scope

- HTTP management server and static React dashboard.
- Read-only GET endpoints: `/health`, `/ready`, `/stats`, `/queues`
  and `/exchanges`.
- Liveness/readiness responses derived from the embedded broker's readiness.
- Queue depth/consumer counts and exchange type/binding counts.
- Aggregate broker counters and pool statistics.
- Embedded broker/AMQP listener startup and web-only fallback if the AMQP
  listener cannot bind.
- Browser dashboard auto-refresh at five-second intervals.

## Explicit current limitations

- No configuration editor or mutating administration API.
- No message browser or browser-side message publisher.
- No Prometheus `/metrics` endpoint in this web service.
- No per-connection remote-address/channel detail endpoint; only aggregate
  active/refused connection counters are exposed.
- The dashboard is observational and must not define or duplicate broker
  messaging semantics.

## Identity

| Field | Value |
|---|---|
| SDP id | `SDP-APP-HYRXMQ-WEB` |
| Name | `hyrxmq-web` |
| Type | Application |
| Parent | `SDP-PROJ-HYRXMQ` |
| Source root | `src/hyrxmq_web/` |
| Mojo entry point | `src/hyrxmq_web/hyrxmq_web.mojo` |
| Frontend root | `src/hyrxmq_web/frontend/` |
| Production artifact | `build/hyrxmq-web` |

Classification: **Application** — a buildable HTTP service with an embedded
broker, listener lifecycle and static browser dashboard.

## Entry points and build

| Entry | Artifact | Behaviour |
|---|---|---|
| `src/hyrxmq_web/hyrxmq_web.mojo` | `build/hyrxmq-web` | Starts embedded broker and AMQP listener; binds HTTP service and serves API/static dashboard. |
| `src/hyrxmq_web/frontend/src/main.tsx` | `frontend/dist/` bundle | React application entry point. |

Canonical Pixi tasks:

- `pixi run hyrxmq-web` — build frontend, compile the native Mojo service and link shutdown support.
- `pixi run hyrxmq-web-run` — run the Mojo entry point through Pixi's JIT path.

Frontend package scripts are documented in `frontend/README.md`.

## Runtime configuration

| Variable | Default | Meaning |
|---|---:|---|
| `HYRXMQ_HOST` | `127.0.0.1` | Bind host for the embedded AMQP listener and HTTP server. |
| `HYRXMQ_WEB_PORT` | `8080` | HTTP management port. |
| `HYRXMQ_PORT` | `5673` | Embedded AMQP listener port. |
| `HYRXMQ_USERS` | built-in development user | Operator-supplied user configuration. |

## Dependencies and direction

- Hyrx Core and embedded broker implementation provide the authoritative
  state and messaging semantics.
- HyrxMQ AMQP service/listener provides broker protocol serving.
- `vendor/flare` supplies the HTTP/TLS networking implementation.

Dependency direction: `hyrxmq-web` may depend on `hyrx` and `hyrxmq`;
neither Core nor the broker may depend on this presentation application.

## Invariants

- The dashboard presents broker state; it does not recreate routing, queue or
  delivery logic.
- Liveness/readiness derives from the embedded broker's actual readiness.
- The HTTP management listener and AMQP listener have separate ports.
- AMQP listener failure must not be represented as AMQP availability merely
  because the HTTP dashboard remains reachable.
- The UI must not display synthetic connection rows or confuse AMQP and HTTP
  port values.

## Source map

See [`docs/COMPONENTS.md`](../../docs/COMPONENTS.md) for the full repository
component map and [`docs/PROJECT_MANDATE.md`](../../docs/PROJECT_MANDATE.md)
for the normative product scope.
