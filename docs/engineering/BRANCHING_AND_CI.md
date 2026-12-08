# Repository branch and verification policy

## Long-lived branches

HyrxMQ uses a deliberately small branch topology:

- `main`: stable, release-quality history. Only accepted release candidates
  are promoted here.
- `development`: the single active integration and development branch.
  Ordinary implementation, refactoring, tests and documentation are committed
  directly here.
- `release-candidate`: a temporary, release-only branch. Create it from
  `development` when a release is being qualified; remove it after promotion
  or abandonment.

Do not create per-feature, per-fix, per-agent or per-task branches. Do not open
routine feature pull requests. Work is integrated directly on `development`.
A release candidate is promoted to `main` only after its qualification gates
pass. The RC branch is not a second permanent development line.

## Verification tiers

### Every development push

`.github/workflows/hyrx-ci.yml` performs:

1. Pixi environment installation from the committed lockfile.
2. Hyrx Core compilation.
3. HyrxMQ broker compilation.
4. Focused Router regression tests, including queue/consumer ownership and
   delivery semantics.

This is intentionally short and deterministic. It is not a substitute for the
full suite.

### Release candidate and scheduled qualification

`.github/workflows/hyrx-qualification.yml` runs independent test groups in
parallel:

- phases 0–2: core semantics;
- phases 3–5: transports and protocol foundations;
- phases 6–8: AMQP and broker behaviour;
- phases 9–10: persistence and lifecycle;
- integration, fuzz, performance and unit/self-test suites.

Each test file runs in isolation, so failures are attributable to individual
files. Matrix jobs report independently; one failure does not cancel the
remaining groups. The assertion self-test includes both a positive case and an
intentional negative case. The latter is counted as passing only when the
assertion fails at runtime after its pre-check marker and execution does not
reach its post-check marker; a compiler/setup failure is not accepted as the
expected failure.

The full qualification workflow runs on pushes to `release-candidate`, weekly,
and by manual dispatch. It does not run the entire long suite on every
`development` push.

## Performance qualification

Microbenchmarks and broker-comparison/soak workloads are not run as ordinary
correctness tests on every push. Performance qualification must use a controlled
host/workload, preserve raw results, and compare repeated runs against a pinned
baseline. CI correctness results must never be represented as performance
certification.

## Release promotion

1. Freeze the intended `development` revision into `release-candidate`.
2. Run fast CI and the full qualification matrix on that revision.
3. Resolve failures on `development`, then refresh the RC from the accepted
   development state and rerun affected gates.
4. Promote the qualified RC to `main`.
5. Tag the release and remove the temporary RC branch.

No release is promoted solely because compilation succeeds.
