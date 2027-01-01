# Container vulnerability scan triage — 1 January 2027

**Disposition:** scan completed; package-level triage recorded; release security
sign-off remains open.

## Scan provenance

| Field | Value |
|---|---|
| Workflow | [Kubernetes lifecycle qualification #76](https://github.com/zharia/HyrxMQ/actions/runs/53192893386) |
| Source revision | `bf3b9d995dc4ab079dea6cca25723a5b2e41acb6` |
| Runtime image | Commit-addressed HyrxMQ test image, Ubuntu 26.04 |
| Scanned image digest | `sha256:9e8f569bf777fad3cc9738d761f16427ec8bab2b8c8facaae6d2fc4e67494d1d` |
| Scanner | Trivy 0.77.0 |
| Image result | 51 package/CVE occurrences; 18 unique CVEs: 15 Medium, 3 Low |
| Threshold | No High or Critical findings; CI threshold passed |
| Source result | 9 scanned source/manifest/dependency targets; zero vulnerability or misconfiguration findings |
| Retained report | CI artifact `hyrxmq-security-and-sbom-bf3b9d995dc4ab079dea6cca25723a5b2e41acb6` (artifact ID 18423705230) |
| SBOM | CycloneDX image SBOM included in the same artifact |

The 51 occurrences are package matches, not 51 distinct vulnerabilities. The
same CVE can be reported against several related runtime packages. Trivy did
not provide a fixed version for the listed Ubuntu 26.04 packages in this
report. A successful threshold check means only that no High/Critical result
was present; it does not mean zero vulnerabilities or a formally accepted
exception.

## CVE-level triage

### OpenSSL — runtime library present

| CVE | Reported component(s) | Trigger described by the advisory | HyrxMQ reachability assessment |
|---|---|---|---|
| [CVE-2026-35190](https://ubuntu.com/security/CVE-2026-35190) | `openssl`, `libssl3t64`, `openssl-provider-legacy` | TLS 1.3 ClientHello processing when the application explicitly sets the Suite B 128-bit minimum-strength certificate flag through `SSL_CTX_set_cert_flags()`. | Neither HyrxMQ product source nor the pinned Flare OpenSSL wrapper calls `SSL_CTX_set_cert_flags()` or sets the Suite B flag. The normal TLS handshake remains in-scope, but the advisory's conditional flag path was not found in the reviewed FFI. |
| [CVE-2026-121481](https://ubuntu.com/security/CVE-2026-121481) | Same OpenSSL packages | Caller invokes `EVP_EncodeBlock()` with an input length close to `INT_MAX`, overflowing output-size arithmetic. | No call to `EVP_EncodeBlock()` was found in HyrxMQ or the pinned Flare OpenSSL wrapper. The broker's configured message ceiling is below 2 GiB, providing an additional bound; retain the package finding for owner disposition, but the described call path is absent from the reviewed code. |
| [CVE-2026-120666](https://ubuntu.com/security/CVE-2026-120666) | Same OpenSSL packages | Application uses AES-SIV and supplies additional authenticated data after the plaintext/ciphertext update. | No AES-SIV cipher selection or API call was found in HyrxMQ or the pinned Flare OpenSSL wrapper. The reviewed AMQP/TLS path uses ordinary TLS ciphers and no AES-SIV sequence; retain the package finding for owner disposition. |
| [CVE-2026-84785](https://ubuntu.com/security/CVE-2026-84785) | Same OpenSSL packages | OpenSSL QUIC receive path buffers excessive out-of-order stream fragments. | The Flare FFI exports generic QUIC AEAD/header-protection helpers implemented with EVP, but does not call OpenSSL's QUIC stream transport APIs. HyrxMQ has no call sites to those helpers and exposes AMQP TCP/TLS (plus separately tested WSS), not QUIC. The advisory's QUIC receive/reassembly path is therefore not reached by the reviewed product call graph. |
| [CVE-2026-88822](https://ubuntu.com/security/CVE-2026-88822) | Same OpenSSL packages | OpenSSL QUIC automated peer detection may use an incompletely initialised address buffer. | The reviewed Flare wrapper has no OpenSSL QUIC peer-detection API calls (`SSL_set_quic_*`/`SSL_QUIC*`), and HyrxMQ has no call sites to its generic QUIC helper exports. The described automated peer-detection path is absent from the product call graph. |
| [CVE-2026-95690](https://ubuntu.com/security/CVE-2026-95690) | Same OpenSSL packages | DTLS fragment reassembly allocates buffers for out-of-sequence handshake fragments. | Neither the Flare OpenSSL wrapper nor HyrxMQ product source uses DTLS APIs or creates a DTLS context. The broker uses stream TLS only; the described DTLS reassembly path is absent. |

**Pinned Flare FFI review:** the exact HyrxMQ submodule revision
`7041eccbc39d59eb4a56fb42d45013b213466cec` was inspected at
`flare/tls/ffi/openssl_wrapper.cpp`, alongside the HyrxMQ product call
sites. It implements ordinary TLS client/server operations,
certificate verification, session handling and generic QUIC AEAD/header-
protection primitives. It does not call `SSL_CTX_set_cert_flags()`,
`EVP_EncodeBlock()`, AES-SIV APIs, DTLS APIs or OpenSSL QUIC transport/
peer-detection APIs. HyrxMQ has no product call sites to the Flare
`flare_quic_aead_seal`, `flare_quic_aead_open` or `flare_quic_hp_mask`
exports. The QUIC helpers in the dependency are generic EVP crypto routines;
they are not the OpenSSL QUIC stream receive or peer-detection paths described
by CVE-2026-84785 and CVE-2026-88822.

This is a source-level call-path assessment, strengthened by the successful
runtime OpenSSL link assertion in fast CI #706. It narrows the six OpenSSL
findings to absent or uncalled conditional APIs on the reviewed HyrxMQ path;
it does not remove the package findings from the SBOM or replace owner
acceptance of residual Medium/Low vulnerabilities.

**OpenSSL disposition:** the six findings are condition-specific; the reviewed
HyrxMQ/Flare call graph does not invoke the affected APIs or protocol paths. The Suite B issue is conditional on an explicit configuration not
identified in source, but the ordinary TLS handshake remains production
relevant.

**Build-linkage evidence (source-level, not yet runtime proof):** the
production Dockerfile copies the pinned Pixi `libssl.so.3` and
`libcrypto.so.3` into `/usr/local/lib`, then sets
`LD_LIBRARY_PATH=/usr/local/lib:/app/build`. This is intended to make the
broker's Flare TLS FFI resolve to the Pixi OpenSSL libraries rather than the
Ubuntu `libssl3t64` package reported by Trivy. The Ubuntu OpenSSL packages remain in the image. The runtime Dockerfile now
contains an `ldd` assertion requiring both `libssl.so.3` and
`libcrypto.so.3` to resolve from `/usr/local/lib`. The production image
build passed this assertion in [fast CI #706](https://github.com/zharia/HyrxMQ/actions/runs/53192893430).
This verifies the Flare TLS FFI's actual dynamic linkage; it does not prove
that no other system utility in the container could load Ubuntu's libraries.

The expired-client and expired-server negative TLS probes passed in
[fast CI #700](https://github.com/zharia/HyrxMQ/actions/runs/53191934523).
Those tests prove certificate-time rejection on the exercised paths; they do
not prove the listed CVEs are unreachable or remediate the package findings.
Keep the OpenSSL update watch active and rerun the scan when Ubuntu publishes
a fixed package.

### GCC / libstdc++ runtime packages

| CVE | Reported packages | Trigger described by the advisory | HyrxMQ reachability assessment |
|---|---|---|---|
| [CVE-2026-114690](https://ubuntu.com/security/CVE-2026-114690) | `gcc-16-base`, `libgcc-s1`, `libgomp1`, `libstdc++6` | libstdc++ parallel search implementation receives crafted search data. | No parallel STL search use was found in HyrxMQ or the pinned Flare C++ FFI source. The FFI uses `std::string`, but does not invoke the affected search overload; compiled Mojo/runtime-library call paths remain outside this source-only check. |
| [CVE-2026-114691](https://ubuntu.com/security/CVE-2026-114691) | Same GCC packages | An excessively large element count to `std::vector<bool>` causes integer wrap and later out-of-bounds access. | No `std::vector<bool>` use was found in HyrxMQ or the pinned Flare C++ FFI source. The compiled runtime package remains present; this source-level absence is not a complete binary call-graph proof. |
| [CVE-2026-115455](https://ubuntu.com/security/CVE-2026-115455) | Same GCC packages | Extracting data into a bitset from a wide-character stream can overflow stack storage. | No wide-character stream extraction or `std::bitset` path was found in HyrxMQ or the pinned Flare C++ FFI source. Treat as condition-specific, with compiled-runtime reachability still pending. |
| [CVE-2026-115456](https://ubuntu.com/security/CVE-2026-115456) | Same GCC packages | `std::from_chars()` reads beyond a non-null-terminated string. | No `std::from_chars()` call was found in HyrxMQ or the pinned Flare C++ FFI source. The compiled runtime's internal call paths remain unproven. |
| [CVE-2026-125709](https://ubuntu.com/security/CVE-2026-125709) | Same GCC packages | Failed byte-at-a-time writes leave a stream buffer in an inconsistent state and can overflow. | No affected byte-at-a-time C++ stream write path was found in HyrxMQ or the pinned Flare C++ FFI source. The runtime package remains present; retain the package finding pending binary/runtime call-path evidence and owner disposition. |

**GCC/libstdc++ disposition:** source review of HyrxMQ and the pinned Flare
C++ FFI found none of the five advisory-specific constructs. The Flare wrapper
uses `std::string` but not parallel search, `vector<bool>`, wide-character
bitset extraction, `from_chars` or the affected stream-write path. This
narrows product-owned call paths but does not prove that the compiled Mojo
runtime or every dependency cannot reach the functions. Keep the group as
*binary/runtime reachability review pending*, not as an accepted exception.

### glibc

| CVE | Reported packages | Trigger described by the advisory | HyrxMQ reachability assessment |
|---|---|---|---|
| [CVE-2026-121757](https://ubuntu.com/security/CVE-2026-121757) | `libc-bin`, `libc-gconv-modules-extra`, `libc6` | Attacker-controlled CP949 input passed through `iconv` with `//IGNORE` can cause an out-of-bounds read. | No CP949 conversion or direct `iconv` call was found in HyrxMQ or the pinned Flare FFI. No product-owned untrusted AMQP-to-CP949 conversion path was identified; compiled runtime/library call paths remain to be checked. |
| [CVE-2026-145112](https://ubuntu.com/security/CVE-2026-145112) | Same glibc packages | Allocation failure during `regcomp`/`regexec` can lead to use-after-free/double-free behaviour. | No `regcomp`/`regexec` call was found in HyrxMQ or the pinned Flare FFI. The source-level call path is absent, but compiled runtime/libc reachability remains open. |

### Base-image utilities and local host components

| CVE | Reported packages | Trigger described by the advisory | HyrxMQ reachability assessment |
|---|---|---|---|
| [CVE-2026-102473](https://ubuntu.com/security/CVE-2026-102473) | `dash` | Local shell user supplies a pathological multi-star pattern to dash pattern matching, causing excessive recursion/CPU. | `dash` is part of the base image. The broker does not expose a shell interface; deployment health/preStop commands are static. Avoid interpolating untrusted data into shell patterns. |
| [CVE-2026-102474](https://ubuntu.com/security/CVE-2026-102474) | `dash` | Local shell user supplies a crafted Unicode escape to the dash printf/echo builtins, causing a small out-of-bounds write. | Same local shell boundary. Static deployment scripts do not take attacker-controlled printf escape sequences. Continue to minimise shell utilities in the runtime image. |
| [CVE-2026-105712](https://ubuntu.com/security/CVE-2026-105712) | `gpgv` | `gpgtar` extraction of an untrusted archive can follow a pre-existing symlink and overwrite an unintended file. | The broker does not extract GPG archives at runtime. The utility is not part of the broker request path; remove it from the runtime image if package dependency constraints permit, otherwise record it as an unused local utility. |
| [CVE-2026-40228](https://ubuntu.com/security/CVE-2026-40228) | `libsystemd0`, `libudev1` | A local `logger -p emerg` invocation combined with `ForwardToWall=yes` can send terminal escape sequences through journald. | The broker emits JSON to stdout and does not invoke `logger` or call the journald API. Host journal policy is operator-owned. Keep the runtime image free of unnecessary systemd tools/libraries where feasible. |
| [CVE-2024-56433](https://ubuntu.com/security/CVE-2024-56433) | `login.defs`, `passwd` | Subordinate-ID defaults can conflict with administrator-assigned local/NFS UID ranges, potentially enabling account takeover in a host configuration with conflicting IDs. | The container uses a fixed non-root service UID/GID and does not provide a user-management interface. Host UID/subuid policy remains operator-owned; verify image creation does not install or expose unnecessary account-management utilities. |

## Actions and release treatment

| Action | Status |
|---|---|
| Confirm source-tree scan has zero reported vulnerability/misconfiguration records | PASS for the scan revision |
| Confirm image has no High/Critical findings under the enforced CI threshold | PASS for the scan revision |
| Verify expired client and server certificate rejection on the TLS paths | PASS in [fast CI #700](https://github.com/zharia/HyrxMQ/actions/runs/53191934523); this is certificate-time behaviour, not CVE closure |
| Verify the broker's actual runtime OpenSSL library resolution with a retained link-map assertion | PASS in [fast CI #706](https://github.com/zharia/HyrxMQ/actions/runs/53192893430); both OpenSSL libraries resolve from `/usr/local/lib` |
| Record all 18 unique CVEs and distinguish package occurrences from unique IDs | DONE in this report |
| Remove unnecessary runtime utilities where this can be done without breaking the broker | OPEN; requires image rebuild and complete matrix rerun |
| Review OpenSSL FFI and runtime provider configuration for TLS key-share, AES-SIV, encoding and protocol reachability | PASS for the pinned Flare FFI source and runtime library resolution; no affected API/protocol call sites found |
| Review GCC/libstdc++ and glibc symbol/call-path reachability in the shipped image | PARTIAL; source-level review found no advisory-specific constructs in HyrxMQ or pinned Flare FFI; compiled-runtime/binary reachability remains OPEN |
| Repeat Trivy scans against the final published image digest | OPEN; PR6 |
| Record owner-approved remediation or time-bounded risk exceptions for residual findings | OPEN; no exceptions are implied by this report |

**Release disposition:** PR2 remains open. This report is a technical triage
and applicability assessment, not an owner-approved risk acceptance and not a
claim that the 18 CVEs are all exploitable through HyrxMQ. A release decision
must attach a fresh scan for the exact published image and a documented
decision for every remaining finding.
