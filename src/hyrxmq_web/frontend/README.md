# HyrxMQ web dashboard frontend

This directory contains the React 19, TypeScript, Vite and MUI single-page
management dashboard served by the separate `hyrxmq-web` Mojo application in
[`../hyrxmq_web.mojo`](../hyrxmq_web.mojo). That companion application embeds
its own HyrxMQ broker and AMQP listener and exposes a read-only HTTP management
API on a separate port. It is not an HTTP feature of the standalone
`hyrxmq-listen` binary. The frontend is a presentation layer; it does not
implement message routing, queue storage, AMQP protocol handling or broker
authority.

## What it displays

The dashboard polls the same-origin read-only HTTP API every five seconds:

| View | Data |
|---|---|
| Overview | Liveness, readiness, node identity, broker counters and buffer-pool statistics |
| Exchanges | Declared exchange names, exchange type and binding count |
| Queues | Declared queue names, depth and consumer count |
| Endpoints | Browser-visible HTTP management address and configured AMQP listener port/transport |
| Connections | Aggregate active/refused connection counters |

The web service currently exposes `GET /health`, `GET /ready`,
`GET /stats`, `GET /queues` and `GET /exchanges`. The Connections view
intentionally shows aggregate counters only: the backend does not yet expose
per-connection remote addresses, channel counts or individual lifecycle state.
The Endpoints view distinguishes the browser-visible HTTP address from the
AMQP listener port; the latter is not an HTTP port.

This interface is observational. There is currently no configuration editor,
message browser/publisher, Prometheus endpoint or per-connection inspection
API. The older static page under `../www/` is a separate legacy asset and is
not the React dashboard served by the current Mojo entry point.

## Architecture

- `src/main.tsx` mounts the React application.
- `src/App.tsx` applies the MUI theme and dashboard shell.
- `src/Dashboard.tsx` owns the five views, polling lifecycle and display
  components.
- `src/api.ts` defines the typed read-only HTTP client and response shapes.
- `src/theme.ts` defines the dark Hyrx palette and MUI component overrides.
- `dist/` is the generated build output; the Mojo `FileServer` serves it.
  Do not edit generated output by hand.

The backend embeds a real `HyrxMQBroker` and starts the AMQP listener on
`HYRXMQ_PORT` (default `5673`). The HTTP management service binds to
`HYRXMQ_WEB_PORT` (default `8080`). Both use `HYRXMQ_HOST` (default
`127.0.0.1`) as their bind host. The web service can remain available in
web-only mode if the AMQP listener cannot bind; the UI must not infer that
AMQP is live merely because the HTTP dashboard is serving.

## Build and run

From the repository root:

```bash
# Complete product build: frontend bundle + native Mojo web service.
pixi run hyrxmq-web

# Run the Mojo entry point through Pixi's JIT execution path.
pixi run hyrxmq-web-run
```

For frontend-only work:

```bash
cd src/hyrxmq_web/frontend
npm ci
npm run dev
npm run build
npm run lint
npm run preview
```

The production build is written to `dist/`. The root Pixi task runs
`npm run build` before compiling `src/hyrxmq_web/hyrxmq_web.mojo` into
`build/hyrxmq-web`.

## Configuration

| Variable | Default | Purpose |
|---|---:|---|
| `HYRXMQ_HOST` | `127.0.0.1` | Bind address for the web service and embedded AMQP listener |
| `HYRXMQ_WEB_PORT` | `8080` | HTTP management service port |
| `HYRXMQ_PORT` | `5673` | Embedded AMQP listener port |
| `HYRXMQ_USERS` | built-in development user | Operator-supplied broker user configuration |

The API is same-origin; deployments behind a reverse proxy should preserve
the management service's path routing and use the externally visible origin.

## Boundaries and references

- Parent application definition: [`../101_definition.md`](../101_definition.md)
- Mojo HTTP/API and embedded-broker implementation:
  [`../hyrxmq_web.mojo`](../hyrxmq_web.mojo)
- Source-wide component map: [`../../../docs/COMPONENTS.md`](../../../docs/COMPONENTS.md)
- Product contract: [`../../../docs/PROJECT_MANDATE.md`](../../../docs/PROJECT_MANDATE.md)

The dashboard must remain a view of broker state, not a second source of
messaging truth. Extend its types from the API contract, and do not present
sample or hard-coded values as live broker observations.


## Dependency security and CI

The committed lockfile was updated by the dashboard CI job after
`npm audit fix --package-lock-only`, `npm ci`, the high-severity audit gate,
lint and production build all succeeded. The audited versions are Vite 8.4.6
and source-map-js 1.3.0; the job reported zero vulnerabilities. The unused
`react-router-dom` dependency and its orphaned lock entries were removed.

The fast-CI dashboard job is responsible for reproducible dependency
installation, security audit, Oxlint and TypeScript/Vite production build.
The workflow persists a generated lockfile update only after the audit,
lint and build steps pass.
