# Toolchain Baseline

## Platform

Hyrx/HyrxMQ targets GNU/Linux and systemd.

## Mojo

Mojo is the primary implementation language.

The exact supported Mojo version must be pinned/recorded by the development
agent after inspecting the actual environment. This document intentionally does
not invent a version.

## Required evidence

Capture:

```text
mojo --version
uname -a
uname -m
ldd --version
systemd --version
```

Also record:

- CPU model and core count;
- RAM;
- kernel version;
- filesystem;
- compiler/toolchain installation source;
- relevant environment variables;
- repository revision.

## Toolchain principles

1. Prefer the official/current Mojo facilities available in the actual
   environment.
2. Do not assume an API exists because an older document or another language
   provides it.
3. Verify APIs by compiling minimal experiments.
4. Keep dependencies minimal.
5. Pin reproducibility where practical.
6. Record toolchain changes as decision records.

## Mojo-specific design relevance

Mojo's ownership and lifetime system is directly relevant to Hyrx because
message buffers, queue nodes, transport buffers and persistence buffers need
explicit ownership semantics.

The development agent must therefore produce small compile-tested experiments
for:

- value ownership;
- borrowing/reference access;
- transfer;
- lifecycle/destruction;
- non-owning buffer views;
- synchronization primitives actually selected.

Do not extrapolate from documentation without compiling the intended pattern.

## CI runner requirements

The HyrxMQ CI runner image must include the Pixi executable as a pre-provisioned
system tool. Workflows must not download or install Pixi during each job.

- **Pixi version:** `0.84.1` (must match the version pinned by
  `.github/workflows/hyrx-ci.yml`).
- **Executable:** `pixi`, available to the runner service account through
  its non-interactive `PATH`.
- **Scope:** install Pixi in the runner image or another durable, image-managed
  location; do not rely on a per-job home-directory bootstrap.
- **Acceptance:** `command -v pixi` must resolve the executable and
  `pixi --version` must report `0.84.1` when run as the runner service
  account.

The workflow remains responsible for installing the repository's locked
project environment from `pixi.lock`. Pre-provisioning Pixi removes the
repeated executable download; it does not replace dependency resolution,
lockfile validation, or project-environment caching.
