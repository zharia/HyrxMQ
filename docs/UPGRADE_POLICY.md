# HyrxMQ upgrade and downgrade policy

**Status:** proposed release policy; actual release source/image digests and
owner approval are required before a production release.

## 1. Compatibility contract

HyrxMQ is a volatile AMQP 0-9-1 broker. It has no persistent broker-state
format, schema migration, WAL migration or data recovery procedure. Upgrades
therefore concern executable compatibility, AMQP behaviour, configuration
and deployment manifests only.

The release manifest must identify:
- exact source commit;
- exact Mojo and Rust toolchains;
- pinned submodule commits and dependency lockfiles;
- OCI image digest;
- CycloneDX SBOM and vulnerability scan reports;
- supported Kubernetes minor range;
- AMQP feature/client matrix and known gaps.

Tags are human-friendly aliases, not deployment identities. Kubernetes
production manifests must use immutable `registry/name@sha256:<digest>`
references rendered by `scripts/render_k8s_release.sh`.

## 2. Upgrade procedure

The first-release profile is a single replica with `Recreate` strategy.
An upgrade is therefore a process replacement and an intentional volatile
state reset.

1. Read the release notes, known-gaps register, AMQP feature matrix and
   security scan/SBOM.
2. Confirm the new image digest and signature/attestation (when published).
3. Confirm the supported Kubernetes version and resource envelope.
4. Notify application owners. Stop or pause publishers at the application
   layer.
5. Update the manifest to the new immutable image digest and apply it.
6. Wait for rollout completion and TCP readiness on 5672.
7. Run an authenticated AMQP smoke test. Recreate exchanges, queues, bindings,
   consumers and application-owned state.
8. Republish data that must be present in the new volatile process.
9. Resume publishers and monitor logs, connection refusal, protocol errors,
   queue depth, unacked deliveries and resource pressure.

No step claims to migrate, retain or recover broker messages across the
upgrade.

## 3. Rollback

Rollback uses the previously approved image digest and the same deployment
procedure. It is not a data rollback: the previous process's in-memory
messages/topology were already lost when the new process replaced it. The
rollback starts another empty process. The application must redeclare
topology and republish its own retained source-of-truth data.

Never describe a Kubernetes Deployment rollback as broker-state recovery.

## 4. Configuration compatibility

Configuration keys and defaults are part of the release contract. A release
must publish a versioned configuration reference with:
- added, removed, renamed and changed settings;
- type, range, default and restart-required/hot-reload behaviour;
- invalid/contradictory configuration behaviour;
- secret source and permissions;
- supported listener/transport profile.

Credential-file SIGHUP reload is a specifically qualified exception.
Kubernetes environment-backed Secret changes require a Pod restart. TLS
certificate replacement also requires restart/redeploy. General configuration
hot reload is not implemented.

Do not rename configuration keys or silently reinterpret units across a
minor/patch release. Breaking configuration changes require a major version
or an explicit migration note and compatibility test.

## 5. Protocol and client compatibility

Every release candidate must run the supported AMQP feature matrix against
Pika, Node `amqplib`, RabbitMQ Java and Go `amqp091-go`. Publish explicit
PASS/NOT PROVEN/UNSUPPORTED status for confirmations, mandatory returns, QoS,
transactions, multiple consumers, heartbeat, TLS/mTLS, reconnect, and
unacknowledged delivery on disconnect.

A new release must not claim transparent automatic recovery merely because a
manual client reconnect test passes. Unsupported methods and behaviours must
fail explicitly with their documented AMQP reply code.

## 6. Versioning and release channels

Use semantic versions for published releases. The source commit and OCI digest
are authoritative even when an image has a semver tag. Do not publish
`latest` as the sole deployment reference.

Release channels:
- candidate: immutable, clearly labelled pre-release image;
- stable: approved semver release plus immutable digest;
- withdrawn: release removed from new-deployment recommendation, with the
  known issue and replacement digest documented.

## 7. Release-owner approval

The product owner must approve:
- compatibility promises and AMQP feature set;
- the workload/capacity envelope and limits;
- supported Kubernetes minors;
- security exceptions and TLS/certificate policy;
- deprecation windows and upgrade cadence;
- rollback/restart state-loss communication.

No automated test can substitute for this product and operational risk
acceptance.
