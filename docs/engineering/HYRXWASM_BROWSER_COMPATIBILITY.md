# HyrxWASM Browser Compatibility

**Current result:** browser qualification passed on all three Playwright-managed engines in two consecutive full-repository runs.  
**Latest full CI run:** [53106438681](https://github.com/zharia/HyrxMQ/actions/runs/53106438681). All four repository jobs passed, including this browser job.  
**Pinned automation runtime:** Playwright 1.66.1, Node.js 22, Ubuntu latest.

## Tested browser matrix

| Engine | Browser build reported by Playwright | Result |
|---|---:|---|
| Chromium | 161.0.8219.4 | Pass |
| Firefox | 162.0.1 | Pass |
| WebKit | 27.2 | Pass |

These are the browser builds downloaded by the pinned Playwright release. The WebKit result is an engine test, not a claim that branded Safari on macOS/iOS has been tested.

## Browser smoke contract

The test is implemented by:

- `src/hyrx_wasm/tests/browser_smoke.html` — same-origin browser fixture.
- `src/hyrx_wasm/tests/browser_smoke.cjs` — Playwright driver.
- `.github/workflows/hyrx-ci.yml` — browser qualification job.

For each engine the test:

1. Loads the real `hyrx.js` wrapper and compiled WASM module through browser `fetch`.
2. Checks the exact current ABI version 1.7.
3. Declares a queue and publishes a message with headers and a high-bit `uint64_t` message ID.
4. Registers a consumer, delivers and reads the payload and metadata.
5. Verifies the unsigned message ID, header round-trip and payload bytes.
6. Acknowledges the delivery, unregisters the consumer and verifies statistics.
7. Fails on uncaught browser page errors.

The job builds the WASM module from source, installs the pinned Playwright browser builds and serves the fixture over same-origin HTTP. It does not substitute Node's WebAssembly runtime for the browser runtime.

## Compatibility policy and limitations

The current qualification policy is **latest pinned Playwright-managed desktop engines**, not a minimum-version support promise. No minimum supported browser versions have yet been selected.

Not yet covered:

- Branded Google Chrome, Microsoft Edge or vendor release channels independent of Playwright's Chromium build.
- Safari on macOS, iOS Safari, Chrome/Firefox on Android or embedded WebViews.
- Older browser versions and minimum-version compatibility.
- Browser workers, shared memory, Atomics, multi-tab coordination or concurrent access. ABI 1.x remains single-threaded and per-instance.
- CSP restrictions, service-worker/offline delivery, cross-origin deployment and production CDN/cache configuration.
- Long-lived browser-tab or worker sessions under a deployment-specific memory budget.

## Remaining browser work

1. Select a minimum supported browser-version policy and support window.
2. Add branded Safari/macOS or mobile-browser qualification if those are deployment targets.
3. Add deployment-specific CSP, asset delivery and worker lifecycle tests where applicable.

Until those decisions are made, the passing matrix establishes current desktop engine compatibility only; it does not imply support for every browser version or device.


## Latest full-repository validation

The same three browser builds passed again in full CI run [53041410414](https://github.com/zharia/HyrxMQ/actions/runs/53041410414), which passed all four repository jobs. This confirms the browser job is part of the green full-repository workflow, rather than only an isolated passing job.


The browser job also passed in full-repository CI [53106438681](https://github.com/zharia/HyrxMQ/actions/runs/53106438681), alongside the native/WASM, Build/Router and persistent broker-image jobs. The latest source-only ABI-08 test increment is newer than that run and awaits its own CI result; the browser matrix itself was not changed by that increment.


The browser matrix passed again in full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585): Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2. The same run passed native/WASM, Build/Router and persistent broker-image jobs. The latest source ABI-08/09 assertions are therefore included in a green full-repository run.


Browser compatibility passed again in full-repository CI [53109131585](https://github.com/zharia/HyrxMQ/actions/runs/53109131585): Chromium 161.0.8219.4, Firefox 162.0.1 and WebKit 27.2. The same run qualified the ABI-10 raw boundary tranche and passed all four jobs.
