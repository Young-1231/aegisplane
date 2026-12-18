"""Focused offline checks for evidence derivation and fault-injection recovery."""
import argparse
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

import run_personal_soak as soak
import test_personal_e2e as e2e


class PersonalRunnerTests(unittest.TestCase):
    def test_summary_preserves_every_raw_record_and_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = soak.Evidence(Path(directory), {"scenario": "soak"})
            evidence.event("failure", ok=False, error="injected")
            evidence.finish("injected")
            raw = [json.loads(line) for line in (Path(directory) / "raw.jsonl").read_text().splitlines()]
            summary = json.loads((Path(directory) / "summary.json").read_text())
            self.assertEqual(raw, summary["records"])
            self.assertFalse(summary["ok"])
            self.assertEqual(len(raw), summary["record_count"])
            with self.assertRaisesRegex(RuntimeError, "must be empty"):
                soak.Evidence(Path(directory), {})

    def test_gpu_outage_restores_after_assertion_failure(self):
        evidence = Mock()
        evidence.command.return_value = subprocess.CompletedProcess([], 1, "", "injected stop failure")
        args = argparse.Namespace(model="aegis-coder", gpu_ssh="gpu-pod", aegis="aegis")
        client = Mock(router_url="http://router")
        with patch.object(e2e, "env_client", return_value=client), \
                patch.object(e2e, "init_repo"), \
                patch.object(e2e, "create_session", return_value=("actor", {})), \
                patch.object(e2e, "exec_session", return_value=subprocess.CompletedProcess([], 0, "", "")), \
                patch.object(e2e, "http_request", return_value=(200, {}, b"")), \
                patch.object(e2e.time, "sleep"), \
                patch.object(e2e, "restore_gpu_services", side_effect=RuntimeError("recovery failed")) as restore:
            with self.assertRaisesRegex(RuntimeError, "injected stop failure"):
                e2e.gpu_outage(evidence, args)
        restore.assert_called_once()
        self.assertTrue(any(call.args[0].get("type") == "gpu_recovery" and call.args[0].get("ok") is False
                            for call in evidence.event.call_args_list))

    def test_recovery_attempts_both_services(self):
        evidence = Mock()
        evidence.command.side_effect = [OSError("start failed"), subprocess.CompletedProcess([], 0, "", ""),
                                        subprocess.CompletedProcess([], 0, "", "")]
        with patch.object(e2e, "http_request", return_value=(200, {}, b"")):
            e2e.restore_gpu_services(evidence, argparse.Namespace(gpu_ssh="gpu-pod", model="aegis-coder"), Mock(router_url="http://router"))
        self.assertEqual([c.args[0][-1] for c in evidence.command.call_args_list[:2]], ["vllm", "tunnel"])


if __name__ == "__main__":
    unittest.main()
