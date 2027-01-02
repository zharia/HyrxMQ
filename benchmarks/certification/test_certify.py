"""Regression tests for the performance certification gate."""
import json
import os
import tempfile
import unittest
from unittest import mock

import certify


class CertificationGateTests(unittest.TestCase):
    def test_tls_benchmark_uses_server_authentication_not_mtls(self):
        broker = certify.Broker(
            binary="/fake/hyrxmq-listen", host="127.0.0.1", port=5672,
            tls=True, cert="/tmp/cert.pem", key="/tmp/key.pem",
        )
        process = mock.Mock()
        process.pid = 4312
        process.poll.return_value = 0
        with mock.patch.object(certify.subprocess, "Popen", return_value=process) as popen:
            broker.start()
        child_env = popen.call_args.kwargs["env"]
        self.assertEqual(child_env["HYRXMQ_TLS_ENABLED"], "true")
        self.assertEqual(child_env["HYRXMQ_TLS_VERIFY_PEER"], "false")
        broker.stop()

    def test_missing_required_tls_metrics_are_incomplete_not_pass(self):
        with open(certify.THRESHOLDS_PATH, encoding="utf-8") as stream:
            thresholds = json.load(stream)
        checks, verdict, failed, skipped = certify.evaluate(
            {}, None, thresholds, "pika", tls_required=True
        )
        self.assertEqual(verdict, "INCOMPLETE")
        self.assertFalse(failed)
        tls_checks = [c for c in checks if c["metric"].startswith("tls_")]
        self.assertEqual(len(tls_checks), 2)
        self.assertTrue(all(c["verdict"] == "SKIP" for c in tls_checks))
        self.assertTrue(skipped)

    def test_raw_socket_fallback_is_not_a_full_certification_pass(self):
        with open(certify.THRESHOLDS_PATH, encoding="utf-8") as stream:
            thresholds = json.load(stream)
        _checks, verdict, _failed, skipped = certify.evaluate(
            {}, None, thresholds, "raw", tls_required=False
        )
        self.assertEqual(verdict, "INCOMPLETE")
        self.assertTrue(skipped)

    def test_preserved_broker_log_survives_later_cleanup(self):
        broker = certify.Broker("/fake", "127.0.0.1", 5672)
        fd, path = tempfile.mkstemp(prefix="hyrxmq-cert-test-")
        os.close(fd)
        broker.log_path = path
        broker.proc = mock.Mock()
        broker.proc.poll.return_value = 0
        broker._log = open(os.devnull, "w", encoding="utf-8")
        broker.stop(preserve_log=True)
        broker.stop()
        self.assertTrue(os.path.exists(path))
        os.unlink(path)


if __name__ == "__main__":
    unittest.main()
