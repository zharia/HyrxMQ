---
layout: page
title: Security
description: Authentication, transport protection, resource boundaries and hostile-input resilience.
permalink: /security/
---
## Security is product correctness
HyrxMQ exposes a network-facing broker surface. Authentication, transport protection, input validation and resource limits are part of the product contract.

## Security domains
- **Transport confidentiality:** TLS configuration and certificate validation.
- **Authentication:** credential verification and supported SASL mechanisms.
- **Authorization:** users, virtual hosts, resource permissions and operation permissions.
- **Input validation:** frame bounds, malformed fields, method sequencing and oversized input.
- **Host isolation:** service identity, filesystem restrictions, capabilities and resource limits.
- **Operational secrets:** credential storage, certificate lifecycle and configuration handling.

## Current caveats
The engineering documentation records controls individually, including those implemented, tested or not yet implemented. Authentication must not be mistaken for fine-grained authorization. A passing TLS handshake does not establish a complete security posture.

Review the [security specification](https://github.com/zharia/HyrxMQ/blob/main/docs/SECURITY.md), [security audit](https://github.com/zharia/HyrxMQ/blob/main/program-increments/v0.0.4/reports/SECURITY_AUDIT.md) and [invariant register](https://github.com/zharia/HyrxMQ/blob/main/docs/SEMANTIC_INVARIANTS.md) before exposing a broker to untrusted networks.
