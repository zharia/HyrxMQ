# Repository branch and verification policy

## Branch topology and workstream ownership

The repository uses a small set of durable, explicitly defined branches. Branches
represent stable development workstreams or release states; they are not
disposable containers for individual features, fixes, tasks or agents.

- `main`: the stable, release-quality line. It receives only significant or
  completed work that is ready to be treated as an accepted project milestone
  or release.
- `development`: the shared integration workstream for changes that span
  workstreams or have no narrower established owner.
- **Named workstream branches**: persistent branches with an explicit,
  documented area of responsibility (for example, `tls-wss-injected-pem`).
  Development belonging to a defined workstream is performed directly on that
  workstream's branch and remains there while the work is in progress.

### Mandatory rules

1. **Do not create separate feature branches.** Feature development, fixes,
   refactoring, tests and documentation are not to be carried out on temporary
   per-feature, per-fix, per-task or per-agent branches.
2. **Use the established workstream branch.** Before changing code, identify
   the defined workstream that owns the change and commit directly to that
   branch. Do not move ongoing work to a newly invented branch merely to
   isolate a feature.
3. **Keep workstream boundaries intact.** Distinct workstreams remain on their
   own named branches. Do not routinely collapse all work into
   `development`, nor merge one workstream into another merely because a
   change has been made. Cross-workstream changes must be deliberately
   integrated where their dependency or shared ownership requires it.
4. **Promote selectively to `main`.** Routine commits and unfinished
   intermediate work remain on their workstream branches. Promote only
   significant or completed work that has the appropriate verification and
   is suitable for the stable project line.
5. **No routine feature pull requests.** The normal workflow is direct commits
   to the appropriate existing workstream branch. Do not create pull requests
   as a substitute for the branch model. Respect branch protections and
   required checks; never bypass them or force-push to achieve integration.
6. **Preserve established branch names and scope.** Do not rename, delete,
   repurpose or replace a defined workstream branch without an explicit
   project-level decision. A new durable workstream branch is appropriate only
   when a genuinely distinct, continuing area of work is established and its
   scope is documented.

A workstream branch is not a feature branch: it has an enduring scope and
continues to carry that workstream's development across multiple changes and
milestones. The fact that a change is small does not justify creating a new
branch; the fact that work is significant does not by itself justify creating
a temporary feature branch.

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

### Release and milestone qualification

`.github/workflows/hyrx-qualification.yml` runs independent test groups in
parallel:

- phases 0–2: core semantics;
- phases 3–5: transports and protocol foundations;
- phases 6–8: AMQP and broker behaviour;
- phases 9–10: protocol robustness, security and lifecycle; broker persistence/recovery is an in-scope product capability and is independently qualified by the persistence E2E workflow;
- integration, fuzz, performance and unit/self-test suites.

Each in-scope test file runs in isolation, so failures are attributable to individual
files. Persistence/WAL/checkpoint/recovery are in-scope HyrxMQ product behaviour;
the separate persistence E2E workflow qualifies the listener, journal, recovery
and failure-containment paths. Matrix jobs report independently; one failure does not cancel the
remaining groups. The assertion self-test includes both a positive case and an
intentional negative case. The latter is counted as passing only when the
assertion fails at runtime after its pre-check marker and execution does not
reach its post-check marker; a compiler/setup failure is not accepted as the
expected failure.

The full qualification workflow runs on its configured release/milestone
triggers, weekly and by manual dispatch. It is not required to run the entire
long suite on every ordinary development push.

## Performance qualification

Microbenchmarks and broker-comparison/soak workloads are not run as ordinary
correctness tests on every push. Performance qualification must use a controlled
host/workload, preserve raw results, and compare repeated runs against a pinned
baseline. CI correctness results must never be represented as performance
certification.

## Promotion to main

1. Identify a significant or completed workstream deliverable; unfinished
   intermediate work remains on its workstream branch.
2. Verify the exact source revision with the checks appropriate to the scope
   and risk of the deliverable. Run the full qualification suite when the
   change is release- or milestone-level.
3. Resolve failures on the owning workstream branch, not on a temporary
   feature branch.
4. Promote the accepted workstream revision to `main` through the repository's
   permitted integration mechanism. Preserve required checks and branch
   protections.
5. Record the promoted milestone or release in the changelog/release
   documentation as appropriate.

Compilation alone is not sufficient evidence for promotion. Promotion is a
deliberate milestone boundary, not the destination for every development
commit.
