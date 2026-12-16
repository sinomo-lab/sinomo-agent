"""Evidence and identity checks for paired committed-write measurements."""

import runpy
import tempfile
import unittest
from pathlib import Path

driver = runpy.run_path(str(Path(__file__).with_name("measure-dfs-write-concurrency.py")))
save = driver["save"]
read = driver["read"]


class Batch(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.nodes = {"node1": "reader", "node5": "left", "node6": "right"}
        base = "/cluster-tests/runs/test/write-latency"
        rule = driver["latency"].POLICIES["w2-n3"]
        self.cfg = {
            "operation": "create",
            "policy": "w2-n3",
            "shards": ["root", "root"],
            "origins": {"node5": ["0:" + base], "node6": ["1:" + base]},
            "peer": "node1",
            "shape": "same",
            "per_writer": 1,
            "batch": "abc",
        }
        self.create = self.root / "case-create"
        self.overwrite = self.root / "case-overwrite"
        for job in [self.create, self.overwrite]:
            job.mkdir()
            for lane, origin in enumerate(self.cfg["origins"]):
                key = f"{job.name}-{lane}"
                sample = {
                    "index": 0,
                    "path": f"{base}/batch-abc/parallel-abc-{lane:02}-000000.bin",
                    "start_ns": 0,
                    "end_ns": 10000,
                    "elapsed_us": 10,
                    "error": None,
                }
                proof = {
                    "hash": key,
                    "object": f"id-{lane}",
                    "version": key,
                    "locations": ["left", "reader"],
                    "placement": {"policy": rule, "source_path": base},
                }
                for phase in ["write", "verify"]:
                    item = {
                        "lane": lane,
                        "node": self.nodes[origin if phase == "write" else "node1"],
                        "samples": [dict(sample, proof=proof if phase == "verify" else None)],
                    }
                    diag = {
                        "lanes": [item],
                        "epoch_ns": lane * 5000,
                        "elapsed_ns": 10000,
                        "unix_end_ns": lane * 5000 + 10000,
                    }
                    save(job / f"{phase}-{origin}.stdout", {"diagnostics": diag})
                    save(job / f"{phase}-{origin}.exit", 0)

    def reduce(self, job):
        return driver["reduce_batch"](job, self.cfg, self.nodes)

    def test_measure_last_finish_from_first_start_not_sum_of_latencies(self):
        result = self.reduce(self.create)
        self.assertEqual(result["batch_ns"], 15000)
        self.assertEqual(result["peak_api_payload_bytes"], 8192)
        self.assertEqual(result["p95_us"], 10)
        self.assertEqual(result["count"], 2)
        self.assertAlmostEqual(result["writes_s"], 2e9 / 15000)
        self.assertEqual(driver["count_failures"](self.create), (0, 0))

    def test_only_an_actual_overwrite_of_the_verified_create_counts(self):
        self.cfg["operation"] = "overwrite"
        with self.assertRaises(FileNotFoundError):
            self.reduce(self.overwrite)
        self.cfg["operation"] = "create"
        created = self.reduce(self.create)
        save(self.create / "result.json", created)
        self.cfg["operation"] = "overwrite"
        self.assertEqual(self.reduce(self.overwrite)["count"], 2)
        path = self.overwrite / "verify-node5.stdout"
        original = read(path)
        for k, bad in [
            ("object", "unexpected"),
            ("version", "case-create-0"),
            ("hash", "case-create-0"),
            ("locations", ["left", "left"]),
        ]:
            with self.subTest(k=k):
                sample = read(path)
                sample["diagnostics"]["lanes"][0]["samples"][0]["proof"][k] = bad
                save(path, sample)
                with self.assertRaises(RuntimeError):
                    self.reduce(self.overwrite)
                save(path, original)

    def test_missing_wrong_node_wrong_filename_or_nonoverlapping_samples_fail(self):
        path = self.create / "write-node5.stdout"
        original = read(path)
        for mutation in [
            lambda d: d["lanes"][0].update(node="right"),
            lambda d: d["lanes"][0]["samples"].clear(),
            lambda d: d["lanes"][0]["samples"][0].update(path="unrelated"),
            lambda d: d["lanes"][0]["samples"][0].update(elapsed_us=42),
            lambda d: d.update(epoch_ns=50000),
        ]:
            report = read(path)
            mutation(report["diagnostics"])
            save(path, report)
            with self.assertRaises(RuntimeError):
                self.reduce(self.create)
            save(path, original)

    def test_uncertain_remote_results_are_not_zero_failures(self):
        path = self.create / "write-node6.stdout"
        data = read(path)
        data["diagnostics"]["lanes"][0]["samples"][0]["error"] = "caller deadline"
        save(path, data)
        self.assertEqual(driver["count_failures"](self.create), (0, 1))
        path.write_bytes(b"")
        save(path.with_suffix(".exit"), 124)
        self.assertEqual(driver["count_failures"](self.create), (None, 1))
        self.assertEqual(driver["count_failures"](self.root), (None, None))


class Placement(unittest.TestCase):
    def test_slow_setup_retains_its_own_verdict(self):
        case = {
            "probe_status": "failed",
            "probe_summary": "slow cold create",
            "probe_diagnostics": {
                "correctness_passed": True,
                "max_p95_us": 100000,
                "operation_latency_us": {
                    "create": {"p95_us": 110000},
                    "overwrite": {"p95_us": 20000},
                },
            },
        }
        setup = driver["fixture_probe_summary"]("setup", case)
        self.assertEqual(setup["status"], "failed")
        self.assertTrue(setup["correctness"])
        self.assertEqual(setup["create_p95_us"], 110000)
        self.assertEqual(setup["overwrite_p95_us"], 20000)
        self.assertIsNone(driver["fixture_probe_summary"]("setup", {})["create_p95_us"])

    def test_shared_content_requires_an_observed_common_holder(self):
        layout = {
            "root": {"primary_node_id": "A", "write_set": ["A", "B", "C"]},
            "services": {"primary_node_id": "C", "write_set": ["A", "B", "C"]},
        }
        samples = [
            {"shard": "root", "proof": {"locations": ["A", "B"]}},
            {"shard": "services", "proof": {"locations": ["C", "D"]}},
        ]
        result = driver["placement_summary"](samples, layout)
        self.assertEqual(result["shared_holders"], [])
        self.assertEqual(result["files_on_primary"], 2)
        self.assertEqual(result["files_outside_write_set"], 1)
        samples[0]["proof"]["locations"].append("D")
        self.assertEqual(driver["placement_summary"](samples, layout)["shared_holders"], ["D"])


class Trace(unittest.TestCase):
    def test_owner_has_to_match_one_exact_client_and_server_rpc(self):
        def span(number, stage, node="A", rpc="r", parents=()):
            return {
                "node": node,
                "process": [node, "daemon", 9, 21],
                "rpc_request_id": rpc,
                "rpc_route": "/dfs/data/namespace",
                "ancestors": list(parents),
                "span_id": number,
                "stage": stage,
                "start_ns": number,
                "duration_ns": 1,
            }

        root = span(1, "dfs.browser.write", rpc="browser")
        call = span(2, "network.service_rpc", parents=[1])
        server = span(3, "network.server", "B")
        worker = span(4, "dfs.message.work", "B", parents=[3])
        admit = span(5, "dfs.admission/initial-scheduler", "B", parents=[3])
        for overrides in ([], [span(6, "network.server", "B")]):
            issues = []
            result = driver["owner_intervals"](
                {"spans": [root, call, server, worker, admit, *overrides]}, {"B": 1}, issues
            )
            self.assertEqual(len(result), 0 if overrides else 1)
            self.assertEqual(bool(issues), bool(overrides))
        issues = []
        short = span(6, "dfs.write.worker_held", "B", parents=[3])
        turn = span(7, "dfs.write.wait_prepare", "B", parents=[3])
        inherited = dict(worker, duration_ns=100)
        result = driver["owner_intervals"](
            {"spans": [root, call, server, inherited, admit, short, turn]}, {"B": 1}, issues
        )
        self.assertFalse(issues)
        self.assertEqual(result[0]["workers"], [short])
        self.assertEqual(result[0]["other_waits"], [turn])
        self.assertEqual(result[0]["wait_ns"], 2)
        exchange = span(7, "dfs.write.exchange", "B", parents=[3])
        driver["owner_intervals"](
            {"spans": [root, call, server, inherited, admit, exchange]}, {"B": 1}, issues
        )
        self.assertIn("missing worker lifetime for r", issues)
        issues = []
        wrong = dict(worker, rpc_request_id="foreign")
        driver["owner_intervals"]({"spans": [root, call, server, wrong, admit]}, {"B": 1}, issues)
        self.assertTrue(issues)

    def test_network_dispatch_cannot_get_a_head_start_on_checkout_release(self):
        def interval(start, length):
            return {"start_ns": start, "duration_ns": length}

        worker = interval(0, 10)
        checkout = interval(2, 7)
        groups = {
            "dfs.write.dispatch": [interval(11, 2)],
            "dfs.write.exchange": [interval(13, 40)],
            "network.service_rpc": [
                dict(interval(12, 35), rpc_route="/dfs/metadata/journal-batch", rpc_request_id="direct"),
                dict(interval(14, 38), rpc_route="/dfs/data/stage-blob", rpc_request_id="outside"),
            ],
        }
        issues = []
        check = driver["dispatch_intervals"]
        held = {"checkout": [checkout], "permit": [interval(0, 10)], "lane": [interval(1, 9)]}
        evidence = check(groups, [worker], held, "owner", issues)
        self.assertFalse(issues)
        self.assertEqual(evidence["first_rpc_after_release_ns"], 2)
        self.assertEqual(evidence["replica_requests"], ["direct", "outside"])
        for call in groups["network.service_rpc"]:
            with self.subTest(call=call["rpc_request_id"]):
                early = dict(groups, **{"network.service_rpc": [dict(call, start_ns=8)]})
                issues = []
                check(early, [worker], held, "owner", issues)
                self.assertIn("replica call or dispatch preceded release for owner", issues)
        for missing in ["dfs.write.dispatch", "network.service_rpc"]:
            issues = []
            self.assertIsNone(check({**groups, missing: []}, [worker], held, "owner", issues))
            self.assertTrue(issues)
        issues = []
        check(groups, [worker], {**held, "checkout": [interval(2, 10)]}, "owner", issues)
        self.assertIn("checkout held during replica dispatch or wait for owner", issues)
        issues = []
        check(groups, [worker, interval(52, 8)], held, "owner", issues)
        self.assertIn("worker held during replica dispatch or wait for owner", issues)

    def test_maxima_do_not_join_across_processes_captures_or_other_calls(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "A").mkdir()
            save(root / "manifest.json", {"capture_id": "selected"})

            def record(capture, span, active):
                return {
                    "capture_id": capture,
                    "sequence": active,
                    "fields": {
                        "active_writes": active,
                        "inline_append": "Commit",
                        "successor_state": "queued",
                    },
                    "spans": [{"span_id": span}],
                }

            for start in (10, 20):
                page = {
                    "process": {
                        "node_id": "A",
                        "process_role": "agent",
                        "process_id": 4,
                        "started_at": start,
                    },
                    "records": [
                        record("selected", 2, start // 10),
                        record("selected", 2, start // 10),
                        record("old", 2, 14),
                        record("selected", 18, 9),
                    ],
                }
                save(root / "A" / f"traces-{start}.json", page)

            def span(identity, stage, at):
                return {
                    "node": "A",
                    "process": ["A", "agent", 4, 10],
                    "span_id": identity,
                    "stage": stage,
                    "start_ns": at,
                    "duration_ns": 2,
                    "ancestors": [] if identity == 10 else [10],
                    "rpc_request_id": "call-A",
                    "rpc_route": "/daemon/dfs/browser/write-file",
                }

            report = {
                "spans": [
                    dict(span(10, "network.server", 0), duration_ns=15),
                    span(1, "dfs.browser.write", 0),
                    span(9, "dfs.message.work", 1),
                    span(11, "dfs.write.worker_held", 1),
                    span(12, "dfs.write.permit_held", 1),
                    span(13, "dfs.write.lane_held", 1),
                    span(14, "dfs.write.checkout_held", 1),
                    span(8, "dfs.admission/initial-scheduler", 0),
                    span(7, "dfs.write.prepare_content", 5),
                    span(16, "dfs.write.dispatch", 7),
                    span(17, "dfs.write.dispatch", 8),
                    span(26, "dfs.write.dispatch", 9),
                    span(2, "dfs.write.exchange", 10),
                    span(3, "dfs.write.exchange", 11),
                    span(4, "dfs.write.exchange", 12),
                    dict(
                        span(19, "network.service_rpc", 9),
                        rpc_route="/dfs/metadata/journal-batch",
                        rpc_request_id="replica",
                    ),
                ],
                "complete": True,
                "issues": [],
                "root_count": 1,
                "joined_rpcs": 5,
            }
            stats = driver["trace_stats"](root, report, {"A": 1}, {"A": 1})
            self.assertTrue(stats["complete"])
            self.assertEqual(stats["nodes"][0]["active_writes"], 1)
            self.assertEqual(
                driver["read"](root / "successors.json"),
                [
                    {
                        "node": "A",
                        "process": ["A", "agent", 4, 10],
                        "point": "Commit",
                        "state": "queued",
                        "count": 1,
                    }
                ],
            )
            self.assertEqual(stats["nodes"][0]["peak_exchange"], 2)
            self.assertEqual(stats["nodes"][0]["earliest_rpc_after_release_us"], 6 / 1000)
            for key in ("peak_workers", "peak_permit", "peak_lane", "peak_checkout"):
                self.assertEqual(stats["nodes"][0][key], 1)
            incomplete = dict(report, spans=[s for s in report["spans"] if s["span_id"] != 14])
            self.assertFalse(driver["trace_stats"](root, incomplete, {"A": 1}, {"A": 1})["complete"])
            self.assertEqual(stats["nodes"][0]["wait_ms"], 4 / 1e6)
            self.assertFalse(driver["trace_stats"](root, report, {"B": 1}, {"A": 1})["complete"])


if __name__ == "__main__":
    unittest.main()
