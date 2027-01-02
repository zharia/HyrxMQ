# Security

## Scope

Security is part of product correctness. The current product is a single-node AMQP broker with selectable persistence; the default configuration disables persistence. Security claims below describe tested broker
controls; they do not imply that every control has completed production
qualification.

## Current qualification receipts

The current source and live-client evidence is as follows: [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600) passes production authentication, credential reload, TLS/mTLS policy checks, ACL, authentication-rate limiting and all named deterministic parser/service fuzz regressions; [interop #131](https://github.com/zharia/HyrxMQ/actions/runs/53183536710) passes AMQPS/mTLS for Pika, Node, Java and Go, secret redaction, and structured logging correlation; [stress #25](https://github.com/zharia/HyrxMQ/actions/runs/53183536643) passes live consumer cancellation/backpressure and malformed-frame qualification; and [Kubernetes lifecycle #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624) passes source/image scanning and SBOM generation on the supported 1.36–1.38 cluster matrix. These are bounded probes, not a substitute for the owner-approved production workload envelope or security risk sign-off.

## Implementation status (reconciled 1 January 2027)

| Control | Status | Evidence / boundary |
|---------|--------|---------------------|
| SASL PLAIN authentication | IMPLEMENTED | Per-user credentials; production image rejects missing credentials and the built-in `admin/password` identity in [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600). |
| Per-user virtual hosts and permissions | IMPLEMENTED | Configure/write/read ACLs are enforced at AMQP entry points; the ACL and authentication-rate-limit regressions passed in [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600). |
| Authenticated publisher identity | IMPLEMENTED | `BasicProperties.user_id` is checked against the SASL identity; live TCP probe passed in fast CI #652. |
| TCP TLS 1.3 | PROVEN within probe scope | AMQP-over-TLS handshake and certificate checks in `scripts/interop/tls_probe.py`. |
| Mutual TLS | PROVEN within positive client scope | All four clients passed live AMQPS/mTLS with server verification and required client certificates in [interop run #127](https://github.com/zharia/HyrxMQ/actions/runs/53180640475). Expiry/revocation/renewal/rotation policy remains open. |
| Certificate expiry/revocation policy | NOT FULLY QUALIFIED | OpenSSL performs chain validation; explicit expiry, revocation and renewal policy is still required for release. |
| Credential-file rotation | IMPLEMENTED | SIGHUP reload is atomic with respect to the active user table; malformed candidates preserve the current table. |
| TLS certificate hot reload | NOT IMPLEMENTED | Credential reload does not reload TLS certificates. |
| Connection/message/resource limits | IMPLEMENTED in broker configuration | Connection, frame/message, queue/exchange, memory and unacked-delivery ceilings; adversarial limit qualification remains open. |
| Heartbeat and idle-peer expiry | IMPLEMENTED | Negotiated heartbeat expiry and idle connection checks; live silent-peer qualification passed in fast CI #652. |
| Secret-field log redaction | IMPLEMENTED | Conservative redaction regression and two-session runtime logging probe; selected broker-operation records are correlated and probe secrets are absent ([interop #131](https://github.com/zharia/HyrxMQ/actions/runs/53183536710)). |
| Parser fuzz / adversarial qualification | PARTIAL | ACL, auth-rate, frame-parser, field-table, stateful-method and AMQP codec/service fuzz regressions passed in [fast CI #657](https://github.com/zharia/HyrxMQ/actions/runs/53183536600). Fifty live malformed-frame handshakes followed by a valid broker handshake passed in [stress run #21](https://github.com/zharia/HyrxMQ/actions/runs/53180640445); sustained coverage-guided fuzzing and final security review remain open. |
| Dependency and container vulnerability scans | IMPLEMENTED IN CI; TRIAGE OPEN | Trivy source/image scans and CycloneDX SBOMs are retained for Kubernetes 1.36.8, 1.37.0 and 1.38.0 in [lifecycle run #54](https://github.com/zharia/HyrxMQ/actions/runs/53183536624); the enforced release threshold found no HIGH or CRITICAL issues. Runtime Rustls and AMQP client dependencies have been updated; benchmark-only fixture directories are excluded from the product scan. Residual Medium/Low findings still require remediation or explicit risk-owned exceptions. |

## Dependency and container scan triage

The 1 January 2027 scan report is retained in
[security triage](security/SCAN_TRIAGE_2027-01-01.md). The image scan recorded
51 package-level occurrences across 18 unique CVEs (15 Medium, 3 Low); no
High/Critical findings crossed the enforced threshold. The source/dependency
and manifest scan recorded no vulnerability or misconfiguration findings.
The counts are from the exact test image scanned in Kubernetes run #76, not a
published release image.

The CVE report distinguishes package presence from execution-path
reachability. The exact pinned Flare OpenSSL wrapper revision
`7041eccbc39d59eb4a56fb42d45013b213466cec` has no calls to
`SSL_CTX_set_cert_flags()`, `EVP_EncodeBlock()`, AES-SIV, DTLS or OpenSSL
QUIC transport APIs. It exports generic QUIC AEAD helpers, but HyrxMQ has no
call sites to them. The production-image `ldd` assertion also confirms the
broker's Flare TLS FFI resolves OpenSSL from the copied Pixi libraries in
`/usr/local/lib` (fast CI #706). GCC/libstdc++ and glibc source review found none of the advisory-specific
constructs in HyrxMQ or the pinned Flare FFI; compiled-runtime/binary
reachability and safe package minimisation remain open. Local utility/package
findings also remain subject to package-removal feasibility and owner disposition. No residual finding is a formally accepted risk
exception. PR2 remains open until remaining package reachability, remediation/
owner acceptance and a fresh scan of the actual published release digest are
complete.

## Network security

The first-release network contract must explicitly state:

- SASL PLAIN is required; anonymous and built-in default credentials are
  rejected by the production image.
- TLS and mTLS use OpenSSL certificate validation. The expiry-negative probes passed; the exact supported trust-store,
  not-yet-valid, revocation and renewal/rotation policy remains a PR2 exit item.
- Connection, frame, message, memory, queue and unacked-delivery limits must
  be configured against the approved workload envelope.
- TLS certificate replacement is restart-required; SIGHUP only reloads the
  credential file.
- Credential files must be injected as secrets with restrictive permissions.
  Do not pass passwords in command-line arguments or emit them in diagnostics.

## Authorization

HyrxMQ supports users, virtual hosts and per-user configure/write/read
permissions. Authorization is enforced at the broker's AMQP operations; the
connection's authenticated SASL identity is the authoritative subject.

AMQP `BasicProperties.user_id` is publisher-supplied content, not proof of
identity. When present, HyrxMQ validates it against the SASL-authenticated
username for that same connection before the publish can reach the Router.
A mismatch is rejected with `ACCESS_REFUSED`; valid original property bytes
remain unchanged. Generic AMQP publishers may omit `user_id`.

Downstream consumers must use only the broker-validated identity or trusted
server-side dispatch metadata. Hyrx++ must map that authenticated subject to
a configured Principal through its authority/policy layer. It must never
accept a caller-supplied `PrincipalId`, message-body identity, or unchecked
AMQP property as the authenticated subject.

## Host security

The container runs as a dedicated non-root user. Production hardening still
requires qualification of systemd/Kubernetes controls, resource limits,
filesystem access, address-family restrictions and capability bounds. Do not
enable a hardening control until it has been tested against every supported
operation.

## Hostile input

Existing regression coverage exercises frame bounds, malformed frames,
method sequencing, heartbeat expiry and oversized payloads. Production
qualification must additionally exercise connection storms, authentication
rates, memory exhaustion, slow consumers and resource-limit behaviour under
adversarial load. A malformed client must not crash the broker or corrupt
unrelated connections.

## TLS and shutdown boundary

The plaintext TCP event-driven loop observes SIGTERM/SIGINT on its bounded
poll cadence and closes active peer sockets and per-connection state before
exiting. The TLS listener currently uses a serial blocking read path because
the event-driven reader is not TLS-aware; bounded active-peer shutdown during
a blocked TLS read is not proven and remains a release qualification item.


## Automated supply-chain qualification

The Kubernetes lifecycle workflow runs Trivy source and built-image scans and
retains both JSON reports plus a CycloneDX image SBOM as a 30-day Actions
artifact. The source scan excludes `benchmarks/` and
`vendor/flare/benchmark/`: those Cargo lockfiles are historical comparative
fixtures, not build inputs for the broker or runtime image. Their advisories
remain visible in the benchmark source tree and are not represented as
runtime dependencies.

The production TLS FFI dependency is pinned through the Flare submodule at a
commit that updates the runtime lockfile to rustls 0.23.49, rustls-pki-types
1.16.0 and rustls-webpki 0.103.17. The source scan must pass on the resulting
submodule SHA before this is considered closed. The first image scan found no
Critical or High OS-package advisories, but did report Medium/Low Ubuntu 22.04
packages. Dockerfile stages now upgrade base packages during the build; the
next scan determines the residual set. Do not equate a successful report
upload with zero vulnerabilities.

The deployment manifest uses the project-owned GHCR namespace and is a
release template. `scripts/render_k8s_release.sh` requires a fully qualified
sha256 image digest and rejects mutable tags. The Trivy KSV-0125 registry
allowlist match is a reviewed exception for the project's own GHCR namespace,
not a general waiver for arbitrary registries.
