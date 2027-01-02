"""Regression tests for host/source separation and fail-closed comparisons."""
import unittest

import compare


def complete_capture(source="source-a", cpu="Example CPU"):
    payloads = ("64", "256", "1024", "4096", "16384", "65536")
    cells = {}
    for cell in compare.REQUIRED_CELLS:
        cells[cell] = {
            "status": "OK",
            "throughput": {
                p: {"per_rep": [{"msgs_per_s": 1000.0} for _ in range(5)],
                    "all_verified": True}
                for p in payloads
            },
            # The maintained harness collects p99 latency for 256 B only.
            "latency": {"256": {"summary": {"p99_us": 20.0}}},
        }
    return {
        "started_utc": "2027-01-02T00:00:00Z",
        "host": {
            "cpu_model": cpu, "nproc": 4, "machine": "x86_64",
            "kernel": "7.0", "governor": "performance", "python": "3.14.4",
            "pika_version": "1.4.4", "rabbit_version": "4.4.2",
            "rabbit_image": "rabbitmq:4-management",
            "hyrxmq_git_head": source,
        },
        "cells": cells,
    }


class HostIdentityTests(unittest.TestCase):
    def test_different_source_sha_is_not_a_host_mismatch(self):
        result = compare.compare_host(
            complete_capture("old1234"), complete_capture("new5678")
        )
        self.assertTrue(result["same"])
        self.assertEqual(result["changed"], {})
        self.assertTrue(result["source_revision"]["different"])

    def test_kernel_or_cpu_change_is_detected(self):
        baseline, current = complete_capture(), complete_capture()
        current["host"]["kernel"] = "7.1"
        result = compare.compare_host(baseline, current)
        self.assertFalse(result["same"])
        self.assertEqual(result["changed"]["kernel"], ("7.0", "7.1"))

    def test_actual_cpu_signature_change_is_detected(self):
        result = compare.compare_host(
            complete_capture(cpu="CPU A"), complete_capture(cpu="CPU B")
        )
        self.assertFalse(result["same"])
        self.assertIn("cpu_model", result["changed"])


class CompleteCaptureTests(unittest.TestCase):
    def test_complete_capture_has_no_issues(self):
        self.assertEqual(compare.capture_issues(complete_capture(), "test"), [])

    def test_missing_host_identity_is_incomplete(self):
        current = complete_capture()
        del current["host"]["rabbit_image"]
        issues = compare.capture_issues(current, "current")
        self.assertTrue(any("host identity field rabbit_image missing" in issue
                            for issue in issues))

    def test_missing_required_cell_is_incomplete(self):
        current = complete_capture()
        del current["cells"]["hyrx-uds"]
        issues = compare.capture_issues(current, "current")
        self.assertTrue(any("hyrx-uds status=MISSING" in issue for issue in issues))

    def test_missing_payload_or_repetition_is_incomplete(self):
        current = complete_capture()
        del current["cells"]["hyrx-tcp-docker"]["throughput"]["65536"]
        issues = compare.capture_issues(current, "current")
        self.assertTrue(any("65536 throughput missing" in issue for issue in issues))

        current = complete_capture()
        current["cells"]["hyrx-tcp-docker"]["throughput"]["256"]["per_rep"] = [
            {"msgs_per_s": 1000.0}
        ]
        issues = compare.capture_issues(current, "current")
        self.assertTrue(any("repetitions 1 < 5" in issue for issue in issues))

    def test_missing_latency_probe_is_incomplete(self):
        current = complete_capture()
        del current["cells"]["hyrx-uds"]["latency"]["256"]
        issues = compare.capture_issues(current, "current")
        self.assertTrue(any("hyrx-uds/256 latency p99 missing/invalid" in issue for issue in issues))

    def test_missing_probe_in_one_side_creates_inconclusive_row(self):
        baseline, current = complete_capture(), complete_capture("new-source")
        del current["cells"]["hyrx-uds"]["latency"]["256"]
        rows = compare.compare_cells(baseline, current)
        self.assertTrue(any(
            row[0] == "hyrx-uds" and row[1] == 256 and
            row[2] == "p99_us" and row[6].startswith("INCONCLUSIVE")
            for row in rows
        ))

    def test_payload_missing_from_both_captures_is_inconclusive(self):
        baseline, current = complete_capture(), complete_capture("new-source")
        del baseline["cells"]["hyrx-uds"]["throughput"]["65536"]
        del current["cells"]["hyrx-uds"]["throughput"]["65536"]
        rows = compare.compare_cells(baseline, current)
        self.assertTrue(any(
            row[0] == "hyrx-uds" and row[1] == 65536 and
            row[2] == "msgs_per_s" and row[6].startswith("INCONCLUSIVE")
            for row in rows
        ))

    def test_latency_missing_from_both_captures_is_inconclusive(self):
        baseline, current = complete_capture(), complete_capture("new-source")
        del baseline["cells"]["hyrx-uds"]["latency"]["256"]
        del current["cells"]["hyrx-uds"]["latency"]["256"]
        rows = compare.compare_cells(baseline, current)
        self.assertTrue(any(
            row[0] == "hyrx-uds" and row[1] == 256 and
            row[2] == "p99_us" and row[6].startswith("INCONCLUSIVE")
            for row in rows
        ))


class GateExitTests(unittest.TestCase):
    def test_missing_data_never_returns_pass(self):
        self.assertEqual(compare.gate_exit_code({"same": True}, [], [("cell", "64", "p99")]), 2)

    def test_host_mismatch_is_inconclusive(self):
        self.assertEqual(compare.gate_exit_code({"same": False}, [], []), 3)

    def test_regression_fails(self):
        self.assertEqual(compare.gate_exit_code({"same": True}, [("cell", "64", "rate", -20)], []), 1)

    def test_only_complete_non_regressing_capture_passes(self):
        self.assertEqual(compare.gate_exit_code({"same": True}, [], []), 0)


if __name__ == "__main__":
    unittest.main()
