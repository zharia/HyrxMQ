#!/usr/bin/env bash
# Render the production Kubernetes deployment with an immutable image reference.
# A tag-only reference is intentionally rejected; release images must be pinned
# to their OCI manifest digest, not a mutable tag.
set -euo pipefail

if [ "$#" -ne 1 ]; then
  echo "usage: $0 registry/name@sha256:<64-hex-digest>" >&2
  exit 2
fi

IMAGE_REF="$1"
if ! [[ "$IMAGE_REF" =~ ^[^[:space:]]+@sha256:[a-f0-9]{64}$ ]]; then
  echo "error: IMAGE_REF must be an immutable OCI sha256 digest reference" >&2
  exit 2
fi

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SOURCE="${ROOT}/k8s/deployment.yaml"
if [ ! -f "$SOURCE" ]; then
  echo "error: deployment template not found: $SOURCE" >&2
  exit 1
fi

sed -E "s|^([[:space:]]*image: ).*$|\\1${IMAGE_REF}|" "$SOURCE"
