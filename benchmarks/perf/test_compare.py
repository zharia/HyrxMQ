"""Regression tests for host/source separation in the performance comparator."""
import unittest

import compare


class HostIdentityTests(unittest.TestCase):
    def test_different_source_sha_is_not_a_host_mismatch(self):
        baseline = {
            "started_utc": "2027-01-01T00:00:00Z",
            "host": {
                "cpu_model": "Example CPU", "nproc": 4,
                "pika_version": "1.4.4", "rabbit_version": "4.4.2",
                "hyrxmq_git_head": "old1234", "kernel": "7.0",
            },
        }
        current = {
            "started_utc": "2027-01-02T00:00:00Z",
            "host": {
                "cpu_model": "Example CPU", "nproc": 4,
                "pika_version": "1.4.4", "rabbit_version": "4.4.2",
                "hyrxmq_git_head": "new5678", "kernel": "7.0",
            },
        }
        result = compare.compare_host(baseline, current)
        self.assertTrue(result["same"])
        self.assertEqual(result["changed"], {})
        self.assertTrue(result["source_revision"]["different"])
        self.assertEqual(result["source_revision"]["baseline"], "old1234")
        self.assertEqual(result["source_revision"]["now"], "new5678")

    def test_actual_host_signature_change_is_detected(self):
        baseline = {"host": {"cpu_model": "CPU A", "nproc": 4}}
        current = {"host": {"cpu_model": "CPU B", "nproc": 4}}
        result = compare.compare_host(baseline, current)
        self.assertFalse(result["same"])
        self.assertIn("cpu_model", result["changed"])


if __name__ == "__main__":
    unittest.main()
