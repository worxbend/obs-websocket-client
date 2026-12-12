"""Test smoke-run safety and evidence parsing without Docker or a live OBS process."""

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import real_obs_smoke as smoke

MARKERS = "\n".join(
    (
        "Verified incorrect-password authentication rejection with close code 4009",
        "Verified read-only OBS 32.0",
        "Verified Reidentify acknowledgements preserve the live OBS session",
        "Verified disposable scene creation, switching, event delivery, restoration and removal",
    )
)


class RealObsSmokeTests(unittest.TestCase):
    def test_summary_accepts_real_log_prefixes_and_requires_all_checks(self):
        valid = MARKERS + "\n[info] Tests: 0 failed, 0 ignored, 4 total\n"
        smoke.validate_phase_log(valid, "before-restart")
        for invalid in (
            valid.replace("0 failed", "1 failed"),
            valid.replace("0 ignored", "1 ignored"),
            valid.replace("4 total", "3 total"),
            valid.replace("Verified read-only OBS ", ""),
        ):
            with self.subTest(log=invalid), self.assertRaises(RuntimeError):
                smoke.validate_phase_log(invalid, "before-restart")

    def test_long_digit_run_near_miss_does_not_mask_later_summary(self):
        # The former unanchored search retried every suffix of this digit run.
        log = "9" * 200_000 + " failure\n" + MARKERS + "\n0 failed, 0 ignored, 4 total"
        smoke.validate_phase_log(log, "after-restart")

    def test_malformed_candidate_before_valid_summary_on_same_line(self):
        log = "8 failed, broken ignored, 3 total; prefix0 failed, 0 ignored, 4 total"
        self.assertEqual(smoke.parse_test_summary(log), (0, 0, 4))

    def test_incomplete_and_nondecimal_summaries_are_absent(self):
        for log in (
            "no summary",
            " failed, 0 ignored, 4 total",
            "0 failed, 0 ignored, 4",
            "0 failed, ² ignored, 4 total",
            "0 failed, 0 ignored, broken total",
        ):
            with self.subTest(log=log):
                self.assertIsNone(smoke.parse_test_summary(log))
                phase_log = MARKERS + "\n" + log
                with self.assertRaises(RuntimeError):
                    smoke.validate_phase_log(phase_log, "before-restart")

    def test_summary_preserves_decimal_unicode_and_first_match(self):
        self.assertEqual(smoke.parse_test_summary("٠ failed, ٠ ignored, ٤ total"), (0, 0, 4))
        self.assertEqual(
            smoke.parse_test_summary("1 failed, 0 ignored, 4 total; 0 failed, 0 ignored, 4 total"),
            (1, 0, 4),
        )

    def test_container_inspection_rejects_mounts_and_public_bindings(self):
        valid = {
            "Mounts": [],
            "NetworkSettings": {
                "Ports": {"4455/tcp": [{"HostIp": "127.0.0.1", "HostPort": "12345"}]}
            },
        }
        with patch.object(smoke, "run", return_value=SimpleNamespace(stdout=json.dumps([valid]))):
            self.assertEqual(smoke.inspect_container("owned")[1], 12345)
        for invalid in (
            {**valid, "Mounts": [{"Source": "/host"}]},
            {
                **valid,
                "NetworkSettings": {
                    "Ports": {"4455/tcp": [{"HostIp": "0.0.0.0", "HostPort": "12345"}]}
                },
            },
        ):
            with self.subTest(container=invalid):
                response = SimpleNamespace(stdout=json.dumps([invalid]))
                with (
                    patch.object(smoke, "run", return_value=response),
                    self.assertRaises(RuntimeError),
                ):
                    smoke.inspect_container("owned")

    def test_cleanup_removes_container_even_when_log_copy_fails(self):
        with patch.object(
            smoke.subprocess,
            "run",
            side_effect=[OSError("copy failed"), SimpleNamespace(returncode=0)],
        ) as run:
            with self.assertRaises(OSError):
                smoke.remove_container("owned")
        self.assertEqual(run.call_args_list[-1].args[0], ["docker", "rm", "--force", "owned"])

    def test_start_container_and_provision_helpers_execute_expected_boundaries(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            with (
                patch.object(smoke, "OUT", out),
                patch.object(smoke, "run") as run_mock,
                patch.object(smoke, "inspect_container", return_value=({"Image": "img"}, 44551)),
                patch.object(smoke, "command") as command_mock,
                patch.object(smoke, "write_config") as config_mock,
                patch.object(smoke, "wait_for_xvfb") as xvfb_mock,
                patch.object(smoke, "start_obs") as obs_mock,
            ):
                inspected, port = smoke.start_container("obs-test", "debian:13-slim")
                smoke.provision_obs_container("obs-test", "pw-secret")

            self.assertEqual((inspected, port), ({"Image": "img"}, 44551))
            self.assertEqual(run_mock.call_count, 2)
            self.assertTrue((out / "install.log").exists())
            self.assertEqual(command_mock.call_count, 3)
            self.assertEqual(config_mock.call_count, 3)
            xvfb_mock.assert_called_once_with("obs-test")
            obs_mock.assert_called_once_with("obs-test")

    def test_build_test_env_and_evidence_capture_smoke_metadata(self):
        env = smoke.build_test_env(44551, "pw-secret")
        self.assertEqual(env["OBS_INTEGRATION_DISPOSABLE"], "true")
        self.assertEqual(env["OBS_INTEGRATION_SCENE_MUTATIONS"], "true")
        self.assertEqual(env["OBS_WS_URL"], "ws://127.0.0.1:44551")
        self.assertEqual(env["OBS_WS_PASSWORD"], "pw-secret")

        with patch.object(smoke, "source_digest", return_value="deadbeef"):
            evidence = smoke.build_evidence("debian:13-slim", "sha256:abc", "32.0.1")

        self.assertEqual(evidence["source_sha256"], "deadbeef")
        self.assertEqual(evidence["base_image"], "debian:13-slim")
        self.assertEqual(evidence["base_image_id"], "sha256:abc")
        self.assertEqual(evidence["obs_debian_package"], "32.0.1")
        self.assertEqual(evidence["host_mounts"], [])
        self.assertEqual(evidence["host_bind"], "127.0.0.1")
        self.assertFalse(evidence["streaming_started"])
        self.assertFalse(evidence["recording_started"])

    def test_main_runs_two_phases_cleans_up_and_writes_evidence(self):
        def fake_run(_args, **kwargs):
            kwargs["stdout"].write(MARKERS + "\n[info] Tests: 0 failed, 0 ignored, 4 total\n")
            return SimpleNamespace(returncode=0)

        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            with (
                patch.object(smoke, "OUT", out),
                patch.object(smoke.signal, "signal"),
                patch.object(
                    smoke, "start_container", return_value=({"Image": "sha256:img"}, 44551)
                ),
                patch.object(smoke, "provision_obs_container") as provision_mock,
                patch.object(smoke, "wait_ready"),
                patch.object(smoke, "run", side_effect=fake_run),
                patch.object(smoke, "restart_obs") as restart_mock,
                patch.object(smoke, "query_obs_version", return_value="32.0.1"),
                patch.object(smoke, "source_digest", return_value="digest-1"),
                patch.object(smoke, "remove_container") as remove_mock,
            ):
                smoke.main()

            provision_mock.assert_called_once()
            restart_mock.assert_called_once()
            remove_mock.assert_called_once()
            self.assertTrue((out / "before-restart.log").exists())
            self.assertTrue((out / "after-restart.log").exists())
            evidence = json.loads((out / "evidence.json").read_text(encoding="utf-8"))
            self.assertTrue(evidence["container_removed"])
            self.assertEqual(evidence["obs_debian_package"], "32.0.1")
            self.assertEqual(evidence["source_sha256"], "digest-1")

    def test_main_removes_container_and_omits_evidence_on_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            stale_evidence = out / "evidence.json"
            stale_evidence.write_text("{}", encoding="utf-8")
            with (
                patch.object(smoke, "OUT", out),
                patch.object(smoke.signal, "signal"),
                patch.object(
                    smoke, "start_container", return_value=({"Image": "sha256:img"}, 44551)
                ),
                patch.object(smoke, "provision_obs_container"),
                patch.object(smoke, "run_smoke_phase", side_effect=RuntimeError("phase failed")),
                patch.object(smoke, "remove_container") as remove_mock,
                self.assertRaisesRegex(RuntimeError, "phase failed"),
            ):
                smoke.main()

            remove_mock.assert_called_once()
            self.assertFalse(stale_evidence.exists())
