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

## Base Hyrx runner requirements

The base Hyrx Linux runner is the common host capability layer for Hyrx
projects. It must support native compilation and linking for both Mojo and
Rust. Rust is a base-image dependency, not a toolchain that individual jobs
should download or install.

For Ubuntu/Debian images, provision the native build dependencies during image
construction or controlled host maintenance:

```sh
sudo apt-get update
sudo apt-get install --yes --no-install-recommends \
  build-essential clang lld pkg-config cmake git python3 curl ca-certificates
```

Install Rust through the official `rustup` toolchain manager for the runner
service account. The base image must expose the following commands through
that account's non-interactive `PATH`:

- `rustc`
- `cargo`
- `rustfmt`
- `cargo-clippy`

Use a repository's `rust-toolchain.toml` when present. Otherwise provision the
stable Rust channel and keep the selected version consistent across the Hyrx
runner fleet. Include the `rustfmt` and `clippy` components.

The native packages provide:

- `clang` and `ld.lld` for LLVM/native compilation and linking;
- `cc` and standard development headers for Rust build scripts and native
  dependencies;
- `pkg-config` and `cmake` for crates that discover or build native
  libraries;
- Git and Python 3 for source and build tooling.

The runner service account must be able to execute these tools without
interactive shell initialisation. Validate the environment as that account:

```sh
command -v rustc cargo rustfmt cargo-clippy clang ld.lld cc pkg-config cmake
rustc --version
cargo --version
rustfmt --version
cargo clippy --version
clang --version
ld.lld --version
cc --version
```

The HyrxMQ CI runner image must also include the Pixi executable as a
pre-provisioned system tool. Workflows must not download or install Pixi during
each job.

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

Rust and native build tools are provisioned by the base runner image. Pixi
remains responsible for the repository's locked Mojo/project environment.
