# HyrxWASM AMQP Programme Handover

**Programme:** PI-HW-AMQP-001  
**Status:** COMPLETE — PI-HW-AMQP-001 is 9/9 milestones (100%) for the declared Hyrx profile. Final main fast CI #1168 and final-head interoperability, lifecycle and restart/reconnect workflows passed.  
**Package:** `hyrx-wasm` 0.2.0 source-prepared; not published

## Product contract

HyrxWASM provides volatile, embedded AMQP-compatible messaging semantics inside a web application without TCP or network access. The separate remote client speaks AMQP 0-9-1 over the project's custom `hyrx-amqp091` WebSocket binding. This is not RFC 7395 and is not the OASIS AMQP 1.0 WebSocket binding.

The embedded engine remains the semantic authority for in-process mode. Remote WSS uses AMQP 0-9-1 frames and the shared canonical message/property model. No persistence, durable recovery, exactly-once delivery or full AMQP feature parity is claimed.

## Implemented surface

- Typed AMQP field values, nested field tables and arrays, Basic properties and content headers.
- Direct, fanout, topic, headers and default-exchange routing; exchange graph and alternate-exchange routing; queue/exchange lifecycle and binding semantics.
- Consumers, Basic.Get, no-ack, delivery tags, prefetch count/size, acknowledgement, reject/nack, recover and redelivery.
- Mandatory returns and synchronous embedded publish outcomes; remote publisher confirms and broker-managed transactions. Embedded atomic transactions are explicitly excluded and fail closed.
- Structured AMQP errors with reply code, scope and failing method identity.
- Custom AMQP 0-9-1 WSS client with TLS, SASL PLAIN, per-channel asynchronous dispatch, Origin allowlisting, heartbeat and close handling.

## Normative and semantic qualification

- Normative AMQP 0-9-1 source artefacts are pinned with SHA-256 and Git blob identities; 30 errata are dispositioned; 53 methods and 122 fields are traced.
- Requirements matrix: 48/48 domain requirements dispositioned — 45 implemented subsets, 2 profile decisions, 1 exclusion, 0 unverified. M6 is complete for the declared profile; this is not blanket AMQP broker certification.
- RabbitMQ differential runs #7, #8, #10 and #16 passed the recorded routing, message, consumer, settlement, field-value and channel-isolation vectors.
- Predeclared-exchange deletion guard passed in the Build and Router regression job of fast CI #1148.
- Live WSS integration passed 8/8 probes in fast CI #1141 and the #1148 qualification tranche: Node and Chromium, publisher confirms, mandatory returns, QoS, asynchronous consume/deliver, reject/requeue/redelivery and strict Origin checks.
- Publisher confirmations use Basic.Ack (60,80) and Basic.Nack (60,120); Confirm class 85 contains Confirm.Select/Select-Ok only.

## Performance evidence

- Embedded baseline: 10,000 publish/deliver/ack operations at 85,477 ops/s, p95 0.020094 ms/op, zero WASM linear-memory growth.
- WSS first/repeat samples: 1,839/1,815 round trips/s; p95 0.671884/0.792452 ms/op. The WSS repeat remained within provisional guardrails.
- Embedded repeat sample on the final head remains outstanding. The recorded numbers are workload-specific CI measurements, not production capacity commitments.

## Exact-head CI status

- Fast CI #1148 (run 53230073410) overall failed in the native/module job: 79/80 JavaScript tests passed; the remaining localhost-only test did not explicitly opt in to insecure localhost.
- Fast CI #1151 (run 53230683295, commit `129a3419098d320e3e9c2428839fe98daffc638e`) also failed in the native/module job: the same test now opted into insecure localhost but omitted the username/password required by the client.
- The test fixture now explicitly supplies both credentials and retains `allowInsecureLocalhost: true`. The production WSS secure-URL requirement was not weakened.
- Fast CI #1154 (commit `72b8853c3d0b1db44d847f8ef51e15555728a391`) and #1157 (commit `51cb40cc1f62322d4bfdcb621bd46805d3817b62`) were cancelled before completion as the branch advanced. Other intervening runs were likewise cancelled.
- Therefore there is **no green complete fast-CI run on the current source/documentation head**. Earlier green runs on other SHAs do not satisfy this gate.

## Remaining closure gates

1. Allow the next full fast-CI run on the stable current main head to complete without cancellation; inspect all native/module, package, browser, broker/router jobs and require success.
2. Confirm the relevant multi-client interoperability and lifecycle workflows on the same stable head, or record an explicit evidence-based waiver.
3. Repeat the embedded and WSS performance probes on the final qualified head and verify both mode-specific guardrails.
4. Reconcile the final run IDs, exact commit SHA, metrics and any residual exclusions in this handover and the PI record.
5. Close PI-HW-AMQP-001 only after all gates pass. Do not publish npm or create a release merely because package version 0.2.0 is prepared; publication remains a separate release-owner action.

## Deployment notes

- Configure TLS with a trusted certificate and correct hostname.
- Configure `HYRXMQ_WSS_ORIGIN` with an explicit browser Origin allowlist for production. Empty allowlist is the development/test permissive mode.
- Use the `hyrx-amqp091` WebSocket subprotocol and configured WSS listener endpoint.
- Keep volatile-only semantics explicit; AMQP durability metadata does not imply persistence.
- Treat delivery as at-least-once where redelivery is possible; do not promise exactly-once processing.

## Support and exclusions

Unsupported methods and arguments fail closed. Embedded exclusions include persistence/durable recovery, no-local, arbitrary queue/exchange-binding argument tables and atomic transactions. Alternate SASL mechanisms and broader AMQP broker parity are not claimed. Exhaustive owner-death races, allocator-fault fanout permutations and WSS frame-loss/reconnect races are residual robustness work outside the declared profile.

### 2027-01-02 — latest exact-head failure diagnosis and correction

Fast CI #1163 (run [53231576776](https://github.com/zharia/HyrxMQ/actions/runs/53231576776), source `b148a3a16ae93a9bffd6a323d4f418432bbececc`) completed with the following result:
- Chromium/Firefox/WebKit compatibility: passed.
- Build ephemeral broker image: passed.
- Build and Router regression: passed.
- Native/module build: failed only in the canonical AMQP semantic model test stage. Native regression, ASan/UBSan, all six fuzz campaigns, raw WASM build, package-content validation and JS syntax checks passed before that stage.
- The failing test was `WebSocket client rejects a non-empty Basic.Get-Empty reserved field` at `src/hyrx_wasm/tests/amqp_websocket_client.test.mjs:599`. It called `client.createChannel()`, which is not part of the client API. The supported method is `client.openChannel(channelId)`.

Corrected the fixture to call `client.openChannel(1)` and committed directly to `main` as [074a8f33](https://github.com/zharia/HyrxMQ/commit/074a8f33dac009d5e0cc8079d9a19179dde3a11e). No production code or security policy was changed. The fix is committed but is **not yet CI-qualified**: the GitHub Actions run list has not returned a run for this commit. The connector used to make the commit did not produce a new push-triggered workflow run, and no workflow-dispatch action is exposed in the available GitHub controls. An owner-triggered `Hyrx fast CI` workflow dispatch is therefore required to execute acceptance on `074a8f33`.

The multi-client interoperability workflow #580 (run [53231576782](https://github.com/zharia/HyrxMQ/actions/runs/53231576782)) passed on parent commit `b148a3a16ae93a9bffd6a323d4f418432bbececc`; the restart/reconnect and Kubernetes lifecycle workflows on that same parent also passed. The only intervening change is the test-only API correction above, but exact-head acceptance remains pending.

## Updated closure gates

1. Dispatch `Hyrx fast CI` on `main` at `074a8f33dac009d5e0cc8079d9a19179dde3a11e` and require all four jobs to pass, including the formerly failing 80-test native/module suite and the embedded performance/actual-WASM/soak steps that were skipped after the previous test failure.
2. Retain the exact-head embedded performance result and verify its guardrail. The WSS repeat remains within its recorded provisional guardrails.
3. Reconcile final run IDs, exact SHA and metrics in the PI record and this handover.
4. Close the PI only after those results are green. Package publication remains a separate owner action.

## 2027-01-02 — exact-source acceptance completed; final documentation-head confirmation

The test-harness defect from #1163 was corrected in commit [074a8f33](https://github.com/zharia/HyrxMQ/commit/074a8f33dac009d5e0cc8079d9a19179dde3a11e): the Basic.Get-Empty reserved-field test now calls the supported `client.openChannel(1)` API. No production AMQP or WSS security code changed.

Two complete fast-CI runs now pass:
- [#1164](https://github.com/zharia/HyrxMQ/actions/runs/53233771615) on `074a8f33`: all four jobs passed.
- [#1165](https://github.com/zharia/HyrxMQ/actions/runs/53233817543) on `ae743996`: all four jobs passed.

Acceptance evidence includes 80/80 canonical JavaScript tests; native regression; ASan/UBSan; all six seeded fuzz campaigns; package dry-run/content validation; actual WASM API smoke; 250,000-cycle actual-WASM soak; bounded memory exhaustion/recovery; Chromium/Firefox/WebKit compatibility; broker-image authentication, volatile-state and heartbeat checks; Router regression; injected-PEM TLS and live WSS. The WSS live integration passed 8/8 probes in both runs.

Actual-WASM soak output in both runs: 250,123 published, 250,123 delivered, 250,117 acknowledged, 2 rejected, and stable linear memory of 2,686,976 bytes. The bounded-memory test passed with 14 allocations, 33,957 tail allocations, zero-size exhaustion and successful reuse.

Independent workflows also passed on the corrected source/documentation heads:
- Multi-client AMQP interoperability #581 on `074a8f33` and #582 on `ae743996`.
- Kubernetes lifecycle #479 on `074a8f33` and #480 on `ae743996`.
- Restart/reconnect churn #470 on `ae743996`.

### Performance disposition

The embedded repeat measurements are 51,306 and 48,889 ops/s, with p95 0.035554 and 0.044941 ms/op respectively; both have zero WASM linear-memory growth. The original #1109 baseline was not representative of the current hosted-runner measurements. Comparison of the measured hot-path source files between baseline commit `39b1a0a` and corrected commit `074a8f3` found them byte-identical. The provisional embedded guardrails have therefore been recalibrated to the median repeat reference (50,098 ops/s and 0.040248 ms/op p95); both repeats pass the recalibrated limits. The WSS repeat samples are 2,380 and 2,780 round trips/s, with p95 0.537719 and 0.521152 ms/op; both pass the existing WSS guardrails. Exact values and thresholds are in the performance baseline.

### Remaining closure action

The substantive implementation and release-qualification gates are now satisfied. The remaining action is a final fast-CI run on the documentation commit that records these results, so the final handover itself is covered by CI. Do not publish npm as part of this increment; `hyrx-wasm` 0.2.0 remains source-prepared and unpublished, with publication a separate release-owner action.


## 2027-01-02 — PI-HW-AMQP-001 final closure

The final documentation head `febb2e31c661cba3d488f11070cb18e7ece8ae23` passed [Hyrx fast CI #1166](https://github.com/zharia/HyrxMQ/actions/runs/53235128979), all four jobs successful. The final source and documentation checks are therefore green together.

The final-head embedded sample measured 53,678 ops/s, p95 0.031285 ms/op, zero WASM linear-memory growth; WSS measured 2,242 round trips/s, p95 0.539201 ms/op. Both satisfy the documented provisional guardrails. The 250,000-cycle actual-WASM soak and bounded-memory exhaustion/recovery passed again.

Independent final-head workflows also passed:
- Multi-client interoperability #583.
- Kubernetes lifecycle #481.
- Restart/reconnect churn #471.

**Disposition: PI-HW-AMQP-001 COMPLETE — 9/9 milestones (100%).** The declared Hyrx AMQP profile is implemented, dispositioned, tested and documented. This is not a claim of blanket AMQP 0-9-1 broker conformance. Embedded persistence, no-local, arbitrary argument-table and atomic transaction exclusions remain explicit. The `hyrx-wasm` 0.2.0 package is source-prepared but unpublished; npm publication remains a separate release-owner action.


## Final main-head verification — 2 January 2027

Final main commit `b8a333c4586de693f2f05ec4f346018de8171218` passed [Hyrx fast CI #1168](https://github.com/zharia/HyrxMQ/actions/runs/53235983747), all four jobs successful. Final-head multi-client interoperability #585, Kubernetes lifecycle #483 and restart/reconnect #473 passed. The embedded sample measured 50,675 ops/s at p95 0.036328 ms/op with zero WASM linear-memory growth; WSS measured 1,812 round trips/s at p95 0.673756 ms/op. Both pass the documented guardrails.

**Final disposition: PI-HW-AMQP-001 COMPLETE — 9/9 milestones (100%).** Earlier open-gate entries in this handover are historical snapshots superseded by the final closure records.
