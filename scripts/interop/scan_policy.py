#!/usr/bin/env python3
"""Fail a release security gate on HIGH/CRITICAL Trivy findings."""

from __future__ import annotations

import json
import sys
from pathlib import Path

BLOCKING = {"HIGH", "CRITICAL"}


def inspect(path: Path) -> tuple[int, list[str]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    findings: list[str] = []
    count = 0
    for result in data.get("Results", []):
        target = result.get("Target", "unknown target")
        for vulnerability in result.get("Vulnerabilities") or []:
            severity = str(vulnerability.get("Severity", "UNKNOWN")).upper()
            if severity in BLOCKING:
                count += 1
                findings.append(
                    f"{path.name}: {severity} {vulnerability.get('VulnerabilityID')} "
                    f"{vulnerability.get('PkgName')}@{vulnerability.get('InstalledVersion')} "
                    f"target={target} fixed={vulnerability.get('FixedVersion') or 'no fixed version listed'}"
                )
        for misconfiguration in result.get("Misconfigurations") or []:
            severity = str(misconfiguration.get("Severity", "UNKNOWN")).upper()
            if severity in BLOCKING:
                count += 1
                findings.append(
                    f"{path.name}: {severity} {misconfiguration.get('ID')} "
                    f"{misconfiguration.get('Title')} target={target}"
                )
    return count, findings


def main() -> int:
    if len(sys.argv) < 2:
        print(f"usage: {sys.argv[0]} TRIVY_JSON [TRIVY_JSON ...]", file=sys.stderr)
        return 2
    total = 0
    for name in sys.argv[1:]:
        path = Path(name)
        if not path.is_file():
            print(f"missing scan report: {path}", file=sys.stderr)
            return 2
        count, findings = inspect(path)
        total += count
        for finding in findings:
            print(f"BLOCK: {finding}")
        print(f"{path}: blocking_findings={count}")
    if total:
        print(f"RELEASE_SECURITY_SCAN=FAIL blocking_findings={total}")
        return 1
    print("RELEASE_SECURITY_SCAN=PASS no HIGH or CRITICAL vulnerabilities/misconfigurations")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
