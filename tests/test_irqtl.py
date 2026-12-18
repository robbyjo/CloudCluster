import hashlib
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cloudcluster import irqtl


class ObserverTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.now = datetime.now(timezone.utc)
        self.secret = "private-value-must-not-appear"
        self.reports = {
            name: dict(active_models=2, queued_models=38, failed_models=1,
                       worker_hosts={self.secret: 2}, stage=self.secret)
            for name in ("eQTL", "irQTL")
        }
        self.reports["ledger"] = {"hosts": {
            self.secret: dict(total_slots=6, eQTL_active=2, reserved_irQTL=1),
            self.secret + "::cuda": dict(total_slots=3, eQTL_active=0, reserved_irQTL=0),
            "other": dict(total_slots=1, eQTL_active=2, reserved_irQTL=0),
            "workspace-for-other": dict(total_slots=1, eQTL_active=0, reserved_irQTL=0),
        }}
        self.reports["maintenance"] = {"max_combined_native_models": {self.secret: 2}}
        self.reports["census"] = {"alerts": [], "assays": {
            name: dict(target=100, accepted=59, no_candidates=1, remaining=40,
                       unresolved_failures=0, invalid_receipts={}, accepted_last_60m=3,
                       fully_verified=False, drain_evidence=self.secret)
            for name in ("eQTL", "irQTL")
        }}
        self.reports["disk"] = dict(expected=2, observed=2, volumes=2, filesystems=[
            dict(host=self.secret, mount=self.secret, status="ok", free_gib=130.5, floor_gib=96),
            dict(host="other", status="ok", free_gib=200, floor_gib=96),
        ])
        for name, row in self.reports.items():
            if name != "maintenance":
                row["utc"] = self.now.isoformat()
            self.write(name)

    def path(self, name):
        return self.root / irqtl._PATHS[name]

    def write(self, name):
        path = self.path(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.reports[name]), encoding="utf-8")

    def observe(self):
        report = irqtl.observe(self.root)
        self.assertNotIn(self.secret, json.dumps(report, allow_nan=False))
        return report

    def terminal(self, *, native=True, age=20000):
        def when(seconds):
            return (self.now - timedelta(seconds=age - seconds)).isoformat()

        failed = 0 if native else 1
        stage = "complete" if native else "isolated-failures-review"
        self.reports["eQTL"].update(
            utc=when(0), stage=stage, full_gene_target=53912, complete_panels=35,
            verified_models=53912 - failed, no_candidate_traits=0, active_models=0,
            queued_models=0, failed_models=failed, worker_hosts={self.secret: 0})
        ledger = self.reports["ledger"]
        ledger.update(utc=when(1), version=1, eqtl_complete=True)
        for name, lane in ledger["hosts"].items():
            only = name.endswith("::cuda")
            lane.update(eQTL_active=0, eQTL_only=only, ir_available=0 if only else lane["total_slots"])
        self.reports["census"]["assays"]["eQTL"].update(
            target=53912, accepted=53912, remaining=0, no_candidates=0, fully_verified=True,
            primary_stage=stage, primary_active=0, primary_queued=0, primary_live=False,
            primary_reported_failed=failed, primary_reported_verified=53912 - failed,
            compute_drained=True, all_expected_receipts=True, primary_utc=when(0),
            drain_evidence="primary-terminal")
        for name in ("eQTL", "ledger", "census"):
            self.write(name)
        self.cert = dict(utc=when(2), assay="eQTL", verified=True, all_families_fully_checked=True,
                         planned=53912, accepted=53912, no_candidates=0, drain_evidence="primary-terminal",
                         membership_source_sha256="a"*64, all_result_and_audit_sha256="b"*64)
        self.handoff = dict(utc=when(3), note=self.secret)
        if native:
            self.handoff["existing_native_handoff"] = True
        else:
            self.handoff.update(all_lane_limits_preserved=True, before_sha256="c"*64,
                                after_sha256=hashlib.sha256(self.path("ledger").read_bytes()).hexdigest())
        self.seal()

    def seal(self):
        payload = json.dumps(self.cert, indent=2).encode() + b"\n"
        (self.root / irqtl._CERTIFICATE).write_bytes(payload)
        self.handoff["verified_eQTL_sha256"] = hashlib.sha256(payload).hexdigest()
        (self.root / irqtl._HANDOFF).write_text(json.dumps(self.handoff))

    def test_terminal_progress_and_static_allocation_preserve_ages(self):
        for native, age in ((True, 20000), (False, 20000), (True, 45), (True, 181)):
            with self.subTest(native=native, age=age):
                self.terminal(native=native, age=age)
                report = self.observe()
                self.assertEqual((report["status"], report["alerts"]), ("ok", []))
                self.assertEqual(report["sources"]["eQTL"]["state"], "terminal")
                self.assertEqual(report["sources"]["ledger"]["state"], "static")
                self.assertGreaterEqual(report["sources"]["eQTL"]["age_seconds"], age)
                self.assertGreaterEqual(report["sources"]["ledger"]["age_seconds"], age-1)
                self.assertEqual(report["sources"]["irQTL"]["state"], "fresh")
                self.assertEqual(report["capacity"]["basis"], "static_allocation")
                self.assertEqual(report["capacity"]["allocated_irQTL_slots"], 8)
                self.assertNotIn("reported_slots_before_caps", report["capacity"])
                self.assertNotIn(self.handoff["verified_eQTL_sha256"], json.dumps(report))
                self.assertNotIn("a"*64, json.dumps(report))

    def test_terminal_proof_never_excuses_stale_live_inputs(self):
        for name in ("irQTL", "disk", "census"):
            with self.subTest(name=name):
                self.terminal()
                self.reports[name]["utc"] = (self.now-timedelta(hours=2)).isoformat()
                self.write(name)
                report = self.observe()
                self.assertEqual(report["status"], "unknown")
                self.assertIn(name + ".stale", report["alerts"])
                if name == "census":
                    self.assertIn("eQTL.stale", report["alerts"])
                    self.assertIn("ledger.stale", report["alerts"])
                else:
                    self.assertEqual(report["alerts"], [name + ".stale"])
                self.reports[name]["utc"] = self.now.isoformat()
                self.write(name)

    def assert_unconfirmed(self, alert="handoff.unconfirmed"):
        report = self.observe()
        self.assertEqual(report["status"], "unknown")
        self.assertIn(alert, report["alerts"])
        self.assertNotIn("eQTL", report["queues"])
        self.assertFalse(report["capacity"])
        self.assertNotIn("handoff_verified", report["sources"]["eQTL"])
        for name in ("eQTL", "ledger"):
            if report["sources"][name]["state"] == "stale":
                self.assertIn(name + ".stale", report["alerts"])

    def test_missing_tampered_and_malformed_proof_never_unlocks_static_ledger(self):
        for path in (irqtl._CERTIFICATE, irqtl._HANDOFF):
            for replacement in (None, b"{}", b'{"utc":0,"utc":1}', b" " * irqtl._MAX_BYTES + b"{}"):
                with self.subTest(path=path, size=len(replacement or b"")):
                    self.terminal()
                    if replacement is None:
                        (self.root / path).unlink()
                        self.assert_unconfirmed("handoff.missing")
                    else:
                        (self.root / path).write_bytes(replacement)
                        self.assert_unconfirmed()
        self.terminal()
        with (self.root / irqtl._CERTIFICATE).open("ab") as stream:
            stream.write(b" ")
        self.assert_unconfirmed()
        self.terminal(native=False)
        with self.path("ledger").open("ab") as stream:
            stream.write(b" ")
        self.assert_unconfirmed()

    def test_hash_alone_cannot_vouch_for_inconsistent_terminal_metadata(self):
        for key, value in (("verified", 1), ("all_families_fully_checked", False),
                           ("assay", "irQTL"), ("accepted", 53911), ("no_candidates", True),
                           ("planned", 53911), ("drain_evidence", "unconfirmed"),
                           ("membership_source_sha256", None), ("utc", self.now.isoformat())):
            with self.subTest(field=key):
                self.terminal()
                self.cert[key] = value
                self.seal()
                self.assert_unconfirmed()
        for key, value in (("existing_native_handoff", 1), ("all_lane_limits_preserved", True),
                           ("after_sha256", "f"*64), ("utc", "2026-01-01"),
                           ("utc", (self.now + timedelta(minutes=2)).isoformat())):
            with self.subTest(field=key):
                self.terminal()
                self.handoff[key] = value
                self.seal()
                self.assert_unconfirmed()

    def test_live_activity_mismatch_or_unreleased_lane_blocks_handoff(self):
        cases = {
            "eQTL": [("stage", "executing"), ("active_models", 1), ("failed_models", 1),
                     ("queued_models", 1), ("worker_hosts", {self.secret: 1}),
                     ("complete_panels", 34), ("verified_models", 0), ("full_gene_target", 53911)],
            "ledger": [("version", True), ("eqtl_complete", 1), ("eqtl_complete", False)],
            "census": [("fully_verified", False), ("primary_live", True), ("primary_active", 1),
                       ("primary_utc", self.now.isoformat()), ("primary_stage", "executing"),
                       ("compute_drained", False), ("all_expected_receipts", False),
                       ("invalid_receipts", {self.secret: 1}), ("unresolved_failures", 1)],
        }
        for name, fields in cases.items():
            for key, value in fields:
                with self.subTest(name=name, key=key):
                    self.terminal()
                    row = self.reports[name]
                    if name == "census":
                        row = row["assays"]["eQTL"]
                    row[key] = value
                    self.write(name)
                    self.assert_unconfirmed()
        for lane, key, value in (("workspace-for-other", "eQTL_active", 1),
                                 (self.secret, "ir_available", 5),
                                 (self.secret + "::cuda", "ir_available", 3),
                                 ("other", "eQTL_only", 0)):
            with self.subTest(field=key):
                self.terminal()
                self.reports["ledger"]["hosts"][lane][key] = value
                self.write("ledger")
                self.assert_unconfirmed()

    def test_terminal_allocation_keeps_roster_and_maintenance_checks(self):
        self.terminal()
        self.reports["disk"]["filesystems"][1]["host"] = "replacement"
        self.reports["maintenance"]["max_combined_native_models"][self.secret] = 0
        self.write("disk")
        self.write("maintenance")
        report = self.observe()
        self.assertEqual(report["status"], "unknown")
        self.assertCountEqual(report["alerts"], ["disk.reporter_set_mismatch", "maintenance.partial_zero"])

    def test_unconfirmed_fresh_terminal_claim_and_stale_active_queue(self):
        self.reports["eQTL"]["utc"] = (self.now-timedelta(hours=5)).isoformat()
        self.write("eQTL")
        self.assertEqual(self.observe()["alerts"], ["eQTL.stale"])
        self.terminal(age=20)
        (self.root / irqtl._HANDOFF).unlink()
        self.assert_unconfirmed("handoff.missing")
        self.terminal()
        self.reports["ledger"]["utc"] = (self.now+timedelta(hours=1)).isoformat()
        self.write("ledger")
        self.assertIn("ledger.future", self.observe()["alerts"])
        self.assert_unconfirmed()

    def test_clean_read_leaves_inputs_unchanged(self):
        def snapshot():
            return {p: (p.stat().st_mtime_ns, p.read_bytes())
                    for p in self.root.rglob("*") if p.is_file()}

        before = snapshot()
        report = self.observe()
        self.assertEqual("ok", report["status"])
        self.assertEqual(2, report["capacity"]["physical_hosts"])
        self.assertEqual(7, report["capacity"]["reported_slots_before_caps"])
        self.assertEqual(34.5, report["disk"]["min_margin_gib"])
        self.assertEqual(38, report["queues"]["irQTL"]["queued_models"])
        self.assertEqual(1, report["census"]["assays"]["eQTL"]["no_candidates"])
        self.assertEqual(before, snapshot())

    def test_zero_caps_with_positive_raw_slots(self):
        for caps, label in [({"other": 0}, "partial_zero"),
                            ({"other": 0, self.secret: 0}, "all_zero")]:
            self.reports["maintenance"]["max_combined_native_models"] = caps
            self.write("maintenance")
            report = self.observe()
            self.assertEqual("attention", report["status"])
            self.assertIn("maintenance." + label, report["alerts"])
            self.assertEqual(len(caps), report["capacity"]["zero_capped_hosts"])
            self.assertEqual(7, report["capacity"]["reported_slots_before_caps"])

    def test_missing_configuration_does_not_assume_open(self):
        self.path("maintenance").unlink()
        report = self.observe()
        self.assertEqual("unknown", report["status"])
        self.assertNotIn("zero_capped_hosts", report["capacity"])
        self.assertIn("maintenance.missing", report["alerts"])

    def test_stale_future_and_naive_reports_are_withheld(self):
        self.reports["irQTL"]["utc"] = (self.now - timedelta(minutes=10)).isoformat()
        self.reports["ledger"]["utc"] = (self.now + timedelta(minutes=1)).isoformat()
        self.reports["disk"]["utc"] = self.now.replace(tzinfo=None).isoformat()
        for name in ("irQTL", "ledger", "disk"):
            self.write(name)
        report = self.observe()
        self.assertEqual("unknown", report["status"])
        self.assertNotIn("irQTL", report["queues"])
        self.assertFalse(report["capacity"])
        self.assertIsNone(report["disk"])
        self.assertCountEqual(["ledger.future", "irQTL.stale", "disk.invalid"], report["alerts"])

    def test_aggregate_alerts_exclude_details(self):
        census = self.reports["census"]
        census["alerts"] = [self.secret]
        census["assays"]["eQTL"]["invalid_receipts"] = {self.secret: 3}
        self.reports["disk"]["filesystems"][0]["status"] = "critical"
        self.write("census")
        self.write("disk")
        report = self.observe()
        self.assertEqual("attention", report["status"])
        self.assertEqual(3, report["census"]["assays"]["eQTL"]["receipt_errors"])
        self.assertCountEqual(["disk.pressure", "census.alerts", "eQTL.review"], report["alerts"])

    def test_incomplete_disk_report(self):
        self.reports["disk"]["observed"] = 1
        self.reports["disk"]["expected"] = 3
        self.write("disk")
        report = self.observe()
        self.assertEqual("unknown", report["status"])
        self.assertCountEqual(["disk.incomplete", "ledger.host_count_mismatch"], report["alerts"])

    def test_duplicate_reporter_cannot_hide_missing_host(self):
        rows = self.reports["disk"]["filesystems"]
        rows[1]["host"] = rows[0]["host"]
        self.write("disk")
        report = self.observe()
        self.assertEqual("unknown", report["status"])
        self.assertEqual(["disk.reporter_count_mismatch"], report["alerts"])
        self.assertEqual(1, report["disk"]["distinct_reporters"])
        self.assertEqual(2, report["disk"]["volumes"])

    def test_equal_counts_cannot_hide_unregistered_host(self):
        unexpected = "unregistered-private-name"
        self.reports["disk"]["filesystems"][1]["host"] = unexpected
        self.write("disk")
        report = self.observe()
        self.assertEqual("unknown", report["status"])
        self.assertEqual(["disk.reporter_set_mismatch"], report["alerts"])
        self.assertEqual(2, report["disk"]["distinct_reporters"])
        self.assertNotIn(unexpected, json.dumps(report))

    def test_inventory_alias_and_multiple_volumes_per_host(self):
        ledger = self.reports["ledger"]["hosts"]
        ledger["local::workspace"] = ledger.pop("other")
        ledger["local::cpu"] = ledger["local::workspace"]
        disk = self.reports["disk"]
        first, second = disk["filesystems"]
        first.update(device="8:16")
        second.update(host="joehanes2", device="8:16", mount="/private-mount")
        disk["filesystems"].append(dict(second, device="8:32", mount="/extra", free_gib=105))
        disk.update(volumes=3, missing={})
        self.write("ledger")
        self.write("disk")
        report = self.observe()
        self.assertEqual("ok", report["status"])
        self.assertEqual(2, report["capacity"]["physical_hosts"])
        self.assertEqual(2, report["disk"]["distinct_reporters"])
        self.assertEqual(3, report["disk"]["counts"]["ok"])
        self.assertEqual(9, report["disk"]["min_margin_gib"])
        for label in ("joehanes2", "local::cpu", "workspace-for-other", "/private-mount", "8:32"):
            self.assertNotIn(label, json.dumps(report))

    def test_partial_coverage_is_unknown_even_with_multiple_good_volumes(self):
        disk = self.reports["disk"]
        disk["filesystems"][1].update(host=self.secret, mount="/second")
        disk.update(observed=1, missing={"other": self.secret})
        self.write("disk")
        report = self.observe()
        self.assertEqual("unknown", report["status"])
        self.assertEqual(["disk.incomplete"], report["alerts"])
        self.assertEqual(1, report["disk"]["distinct_reporters"])
        self.assertEqual(2, report["disk"]["volumes"])

    def test_unusable_or_virtual_reporters_cannot_complete_coverage(self):
        disk = self.reports["disk"]
        for host in (None, "", " ", 3, "::cpu", "workspace-for-other"):
            with self.subTest(host=host):
                disk["filesystems"][1]["host"] = host
                self.write("disk")
                report = self.observe()
                self.assertEqual("unknown", report["status"])
                self.assertEqual(["disk.invalid"], report["alerts"])
                self.assertIsNone(report["disk"])

    def test_contradictory_missing_map_or_duplicate_device(self):
        disk = self.reports["disk"]
        disk["missing"] = {self.secret: "unavailable"}
        self.write("disk")
        self.assertEqual(["disk.invalid"], self.observe()["alerts"])
        disk["missing"] = {}
        disk["filesystems"][0].update(device="8:16")
        disk["filesystems"].append(dict(disk["filesystems"][0]))
        disk["volumes"] += 1
        self.write("disk")
        self.assertEqual(["disk.invalid"], self.observe()["alerts"])

    def test_stale_ledger_prevents_fresh_host_comparison(self):
        self.reports["ledger"]["utc"] = (self.now - timedelta(hours=2)).isoformat()
        self.reports["disk"]["filesystems"][1]["host"] = self.secret + "-new"
        self.write("ledger")
        self.write("disk")
        report = self.observe()
        self.assertEqual(["ledger.stale"], report["alerts"])
        self.assertEqual("unknown", report["status"])

    def test_reject_broken_counts_and_nonfinite_values(self):
        self.reports["census"]["assays"]["irQTL"]["remaining"] = 41
        self.reports["eQTL"]["queued_models"] = True
        self.reports["disk"]["filesystems"][0]["free_gib"] = float("nan")
        self.reports["irQTL"]["active_models"] = self.secret
        self.reports["maintenance"]["max_combined_native_models"]["other"] = -1
        self.reports["ledger"]["hosts"][self.secret]["reserved_irQTL"] = None
        for name in self.reports:
            self.write(name)
        report = self.observe()
        self.assertEqual("unknown", report["status"])
        self.assertTrue(all(v["state"] == "invalid" for v in report["sources"].values()))

    def test_malformed_duplicate_and_oversized_reports(self):
        self.path("ledger").write_bytes(b"{")
        self.path("maintenance").write_bytes(b'{"max_combined_native_models":{},"max_combined_native_models":{}}')
        self.path("disk").write_bytes(b" " * irqtl._MAX_BYTES + b"{}")
        report = self.observe()
        self.assertEqual("unknown", report["status"])
        self.assertCountEqual(["ledger.invalid", "maintenance.invalid", "disk.invalid"], report["alerts"])

    def test_absent_root_is_not_created(self):
        root = self.root / "absent"
        report = irqtl.observe(root)
        self.assertEqual("unknown", report["status"])
        self.assertFalse(root.exists())
        self.assertTrue(all(v["state"] == "missing" for v in report["sources"].values()))
