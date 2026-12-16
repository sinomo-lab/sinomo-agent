#!/usr/bin/env python3
"""Compare committed DFS writes on two existing, fresh, segmented dev clusters.

Mount the candidate CLI read-only at /opt/probe/sinomo on both projects.
Use the readiness and quiet gates before invoking this driver. Repeat with
--reverse on another fresh pair. This driver retains all fixtures and DATA.
"""

import argparse
import collections
import concurrent.futures
import hashlib
import itertools
import json
import os
import re
import runpy
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROFILE = runpy.run_path(str(ROOT / "docker/profile-dfs-writes.py"))
RESOURCES = runpy.run_path(str(ROOT / "docker/runtime_resources.py"))
latency = PROFILE["latency"]
reporter = PROFILE["reporter"]
tables = latency.acceptance.verification_report
save = PROFILE["save"]
NODES = [f"node{i}" for i in range(1, 7)]
CLIENT = "/opt/probe/sinomo"


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def read(path):
    return json.loads(path.read_bytes())


def invoke(job, cfg, phase):
    """Coordinate the origins using the single Docker host's wall clock."""
    origins = cfg["origins"]
    start = time.time_ns() + 1_000_000_000 if len(origins) > 1 and phase == "write" else 0

    def worker(alias):
        target = cfg["peer"] if phase == "verify" else alias
        params = {
            "phase": phase,
            "operation": cfg["operation"],
            "batch": cfg["batch"],
            "lanes": ",".join(origins[alias]),
            "replication": cfg["policy"],
        }
        params.update(
            {
                "per-writer": cfg["per_writer"],
                "start-ns": start,
                "separate-parents": str(cfg["shape"] == "separate").lower(),
            }
        )
        cmd = [CLIENT, "test", "run", "cluster.dfs.write-concurrency", "--require-cluster", "--json"]
        for name, value in params.items():
            cmd += ["--param", f"{name}={value}"]
        cmd = ["docker", "exec", f"{cfg['project']}-{target}-1", *latency.bounded_probe_command(cmd, 120)]
        prefix = job / f"{phase}-{alias}"
        save(prefix.with_suffix(".command.json"), cmd)
        try:
            result = subprocess.run(
                cmd, check=False, capture_output=True, timeout=120 + latency.PROBE_EXEC_DRAIN_SECONDS
            )
        except subprocess.TimeoutExpired as error:
            prefix.with_suffix(".stdout").write_bytes(error.stdout or b"")
            prefix.with_suffix(".stderr").write_bytes(error.stderr or b"")
            save(prefix.with_suffix(".exit"), "timeout")
            raise
        prefix.with_suffix(".stdout").write_bytes(result.stdout)
        prefix.with_suffix(".stderr").write_bytes(result.stderr)
        save(prefix.with_suffix(".exit"), result.returncode)
        require(result.returncode == 0, f"{prefix} exit {result.returncode}")
        report = json.loads(result.stdout)
        diag = report["diagnostics"]
        require(
            report["status"] == "passed"
            and diag["wait_for_commit"] is True
            and diag["benchmark_retries"] == 0
            and diag["payload_bytes"] == 4096
            and diag["phase"] == phase
            and diag["operation"] == cfg["operation"]
            and diag["batch"] == cfg["batch"]
            and diag["replication_scenario"] == cfg["policy"]
            and diag["per_writer"] == cfg["per_writer"],
            f"{prefix} mismatched evidence",
        )
        return diag

    # Verifying sequential origins avoids measuring another route's capacity
    # at a single opposite-segment reader.
    workers = len(origins) if phase == "write" else 1
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(worker, origins))


def reduce_batch(job, cfg, nodes):
    """Require one readback per timed write, and prove overwrite identity."""
    calls, skew = [], {}
    created = {}
    if cfg["operation"] == "overwrite":
        fixture = job.with_name(job.name.removesuffix("-overwrite") + "-create")
        prior = read(fixture / "result.json")["samples"]
        created = {sample["path"]: sample["proof"] for sample in prior}
        require(len(created) == len(prior) == len(cfg["shards"]) * cfg["per_writer"], "incomplete create")
    for origin, lanes in cfg["origins"].items():
        write, verify = [
            read(job / f"{phase}-{origin}.stdout")["diagnostics"] for phase in ("write", "verify")
        ]
        skew[origin] = write["unix_end_ns"] - write["epoch_ns"] - write["elapsed_ns"]
        require(len(write["lanes"]) == len(verify["lanes"]) == len(lanes), "missing lane")
        for spec, w, v in zip(lanes, write["lanes"], verify["lanes"], strict=True):
            lane, base = spec.split(":", 1)
            require(
                int(lane) == w["lane"] == v["lane"]
                and w["node"] == nodes[origin]
                and v["node"] == nodes[cfg["peer"]]
                and v["node"] != w["node"],
                "missing or wrong originating/verifying node",
            )
            require(len(w["samples"]) == len(v["samples"]) == cfg["per_writer"], "missing samples")
            parent = f"{base}/batch-{cfg['batch']}"
            directory = f"{parent}/writer-{int(lane):02}" if cfg["shape"] == "separate" else parent
            last_end = 0
            for i, (sample, checked) in enumerate(zip(w["samples"], v["samples"], strict=True)):
                proof = checked["proof"]
                placement = proof["placement"]
                expected = f"{directory}/parallel-{cfg['batch']}-{int(lane):02}-{i:06}.bin"
                require(
                    sample["index"] == checked["index"] == i
                    and sample["path"] == checked["path"] == expected
                    and sample["error"] is None
                    and checked["error"] is None
                    and all(proof[k] for k in ("hash", "version", "object"))
                    and set(proof["locations"]) <= set(nodes.values())
                    and len(set(proof["locations"])) >= placement["policy"]["min_commit_replicas"]
                    and placement["policy"] == latency.POLICIES[cfg["policy"]]
                    and placement["source_path"] == base
                    and write["elapsed_ns"] >= sample["end_ns"] > sample["start_ns"] >= last_end
                    and sample["elapsed_us"] == (sample["end_ns"] - sample["start_ns"]) // 1000,
                    f"unverified sample {sample}",
                )
                last_end = sample["end_ns"]
                if created:
                    original = created.get(expected)
                    require(
                        original
                        and original["object"] == proof["object"]
                        and original["version"] != proof["version"]
                        and original["hash"] != proof["hash"],
                        f"overwrite did not replace the original version of {expected}",
                    )
                calls.append(
                    dict(
                        sample,
                        lane=int(lane),
                        origin=origin,
                        shard=cfg["shards"][int(lane)],
                        proof=proof,
                        begin=write["epoch_ns"] + sample["start_ns"],
                        end=write["epoch_ns"] + sample["end_ns"],
                    )
                )
    require(
        len({c["path"] for c in calls})
        == len({c["proof"]["hash"] for c in calls})
        == len({c["proof"]["object"] for c in calls})
        == len(calls)
        == len(cfg["shards"]) * cfg["per_writer"],
        "duplicate/missing targets or bytes",
    )
    starts = [c["begin"] for c in calls if c["index"] == 0]
    finishes = [c["end"] for c in calls if c["index"] == cfg["per_writer"] - 1]
    require(max(starts) < min(finishes), "writers did not overlap")
    elapsed = max(finishes) - min(starts)
    api_peak = peak({"start_ns": c["begin"], "duration_ns": c["end"] - c["begin"]} for c in calls)
    summary = tables.latency_summary([c["elapsed_us"] for c in calls])
    del summary["serial_api_ops_per_second"]
    return dict(
        summary,
        writes_s=len(calls) * 1e9 / elapsed,
        peak_api_payload_bytes=api_peak * 4096,
        average_in_flight=sum(c["end"] - c["begin"] for c in calls) / elapsed,
        batch_ns=elapsed,
        first_spread_us=(max(starts) - min(starts)) / 1000,
        clock_check_ns=skew,
        samples=calls,
    )


def fixture_probe_summary(label, case):
    """Keep the latency verdict even when a correct setup supplies a usable directory."""
    diag = case.get("probe_diagnostics") or {}
    samples = diag.get("operation_latency_us") or {}
    return {
        "label": label,
        "status": case.get("probe_status"),
        "summary": case.get("probe_summary"),
        "correctness": diag.get("correctness_passed"),
        "warmup": diag.get("warmup_iterations"),
        "iterations": diag.get("iterations"),
        "create_p95_us": samples.get("create", {}).get("p95_us"),
        "overwrite_p95_us": samples.get("overwrite", {}).get("p95_us"),
        "target_us": diag.get("max_p95_us"),
    }


def placement_summary(samples, layout):
    by_shard = collections.defaultdict(set)
    locations = collections.Counter()
    primary_copies = outside = 0
    for sample in samples:
        shard = sample["shard"]
        holders = set(sample["proof"]["locations"])
        by_shard[shard].update(holders)
        locations[shard, tuple(sorted(holders))] += 1
        primary_copies += layout[shard]["primary_node_id"] in holders
        outside += bool(holders - set(layout[shard]["write_set"]))
    return {
        "locations": [{"shard": s, "nodes": list(k), "files": v} for (s, k), v in sorted(locations.items())],
        "files_on_primary": primary_copies,
        "files_outside_write_set": outside,
        "shared_holders": sorted(set.intersection(*by_shard.values())) if len(by_shard) > 1 else None,
    }


def peak(rows):
    """Overlapping half-open intervals in one clock domain."""
    moments = sorted(
        (at, delta)
        for s in rows
        if s["duration_ns"] > 0
        for at, delta in [(s["start_ns"], 1), (s["start_ns"] + s["duration_ns"], -1)]
    )
    count = high = 0
    for _, delta in moments:
        count += delta
        high = max(high, count)
    return high


PHASE = re.compile(
    r"attachment-phase operation=(posix-write|publish|publish-prepare|publish-commit|authorize) phase=([\w-]+) elapsed_us=(\d+)"
)


def trace_events(capture, report):
    """Only count events under a selected span in its exact process."""
    selected = {(s["node"], tuple(s["process"]), s["span_id"]) for s in report["spans"]}
    capture_id = read(capture / "manifest.json")["capture_id"]
    peaks = collections.defaultdict(dict)
    phases = collections.defaultdict(list)
    successors = collections.Counter()
    seen = set()
    for node in {s["node"] for s in report["spans"]}:
        for path in (capture / node).glob("traces-*.json"):
            page = read(path)
            if not page.get("process"):
                continue
            process = reporter.process_key(page["process"])
            for record in page.get("records", []):
                if record.get("capture_id") != capture_id:
                    continue
                fields = record.get("fields") or {}
                if not any((node, process, span["span_id"]) in selected for span in record.get("spans", [])):
                    continue
                for k in ("queued_writes", "active_writes", "in_flight_bytes", "reserved_calls"):
                    if k in fields:
                        current = peaks[node, process]
                        current[k] = max(current.get(k, 0), int(fields[k]))
                event = PHASE.fullmatch(fields.get("detail", ""))
                append, state = fields.get("inline_append"), fields.get("successor_state")
                if not event and not (append and state):
                    continue
                key = node, process, record["sequence"]
                if key in seen:
                    continue
                seen.add(key)
                if event:
                    phases[node, process, event[1], event[2]].append(int(event[3]))
                if append and state:
                    successors[node, process, append, state] += 1
    rows = []
    for (node, process, operation, phase), values in sorted(phases.items()):
        summary = tables.latency_summary(values)
        del summary["serial_api_ops_per_second"]
        rows.append({"node": node, "process": process, "operation": operation, "phase": phase, **summary})
    save(capture / "phases.json", rows)
    lines = [
        "# Primary write phases",
        "",
        (
            "Each row uses the phase events from the selected operation tree. These elapsed times "
            "are also included in enclosing spans in [the workload tables](WORKLOAD.md)."
        ),
        "",
    ]
    lines += tables.table(
        [
            "Node",
            "Role / PID / start",
            "Operation",
            "Phase",
            "Samples",
            "p50 µs",
            "p95 µs",
            "p99 µs",
            "Max µs",
        ],
        [
            [
                r["node"],
                " / ".join(map(str, r["process"][1:])),
                r["operation"],
                r["phase"],
                r["count"],
                r["p50_us"],
                r["p95_us"],
                r["p99_us"],
                r["max_us"],
            ]
            for r in rows
        ],
    )
    if not rows:
        lines.append("No matching phase events were observed.")
    decisions = [
        {"node": node, "process": process, "point": point, "state": state, "count": count}
        for (node, process, point, state), count in sorted(successors.items())
    ]
    save(capture / "successors.json", decisions)
    lines += ["", "## Inline journal grouping", ""]
    if decisions:
        lines += [
            (
                "Prepare and Commit sample the next claim before revalidation. Writer reports the first "
                "operation’s prepare position for offers reaching the journal. Only the journal append "
                "spans in [the workload tables](WORKLOAD.md) show actual paired appends."
            ),
            "",
        ]
        lines += tables.table(
            ["Node", "Role / PID / start", "Decision", "State", "Events"],
            [
                [r["node"], " / ".join(map(str, r["process"][1:])), r["point"], r["state"], r["count"]]
                for r in decisions
            ],
        )
    else:
        lines.append("No inline successor decisions were observed.")
    (capture / "PHASES.md").write_text("\n".join(lines) + "\n")
    return peaks


def dispatch_intervals(groups, workers, held, rpc, issues):
    """Verify launch, not just the later wait, on one server's process clock."""
    launches = groups["dfs.write.dispatch"]
    waits = groups["dfs.write.exchange"]
    if not launches and not waits:
        return None
    calls = [
        span
        for span in groups["network.service_rpc"]
        if any(route in (span.get("rpc_route") or "") for route in ("journal-batch", "stage-blob"))
    ]
    if not waits or len(waits) != len(launches) or not calls:
        issues.append(f"incomplete replica dispatch coverage for {rpc}")
        return None
    if any(not call.get("rpc_request_id") for call in calls):
        issues.append(f"missing outgoing replica RPC identity for {rpc}")
    first = min(t["start_ns"] for t in launches)
    ends = []
    for label, intervals in {"worker": workers, **held}.items():
        before = [s["start_ns"] + s["duration_ns"] for s in intervals if s["start_ns"] <= first]
        if not before:
            issues.append(f"missing {label} release before replica dispatch for {rpc}")
            return None
        ends.append(max(before))
        for span in [*launches, *waits]:
            if any(
                s["start_ns"] < span["start_ns"] + span["duration_ns"]
                and span["start_ns"] < s["start_ns"] + s["duration_ns"]
                for s in intervals
            ):
                issues.append(f"{label} held during replica dispatch or wait for {rpc}")
                break
    first_call = min(s["start_ns"] for s in calls)
    if first_call < first or first < max(ends):
        issues.append(f"replica call or dispatch preceded release for {rpc}")
    return {
        "launches": launches,
        "replica_requests": [s["rpc_request_id"] for s in calls],
        "first_rpc_after_release_ns": first_call - max(ends),
    }


def owner_intervals(report, expected, issues):
    """Use only the primary's own handler for each verified browser call."""
    spans = report["spans"]

    def below(row, parent):
        return (
            row["node"] == parent["node"]
            and row["process"] == parent["process"]
            and parent["span_id"] in row["ancestors"]
        )

    servers = [s for s in spans if s["stage"] == "network.server" and s["node"] in expected]
    namespace = "/dfs/data/namespace"
    clients = [s for s in spans if s["stage"] == "network.service_rpc" and s["rpc_route"] == namespace]
    roots = [s for s in spans if s["stage"] == "dfs.browser.write"]
    seen, rows = set(), []
    for root in roots:
        requests = [s["rpc_request_id"] for s in clients if below(s, root)]
        if requests:
            targets = [s for s in servers if s["rpc_route"] == namespace and s["rpc_request_id"] in requests]
        else:
            # A local call can be served under the browser envelope itself.
            targets = [
                s for s in servers if s["rpc_route"] == "/daemon/dfs/browser/write-file" and below(root, s)
            ]
        if len(targets) != 1 or len(requests) > 1 or not root["rpc_request_id"]:
            issues.append(f"ambiguous owner of browser RPC {root['rpc_request_id']}")
            continue
        server = targets[0]
        rpc = server["rpc_request_id"]
        if not rpc or rpc in seen:
            issues.append(f"missing or duplicate owner RPC {rpc}")
            continue
        seen.add(rpc)
        groups = collections.defaultdict(list)
        for s in spans:
            if below(s, server):
                groups[s["stage"]].append(s)
        # A detached peer task inherits its tracing context. Only the
        # sibling interval ends when the originating worker gives up its lane.
        workers = groups["dfs.write.worker_held"] or groups["dfs.message.work"]
        if (groups["dfs.write.worker_held"] or groups["dfs.write.exchange"]) and (
            len(groups["dfs.write.worker_held"]) != len(groups["dfs.message.work"])
        ):
            issues.append(f"missing worker lifetime for {rpc}")
        scheduler = groups["dfs.admission/initial-scheduler"] + groups["dfs.write.reentry"]
        other = (
            groups["dfs.write.wait_turn"]
            + groups["dfs.write.wait_prepare"]
            + groups["dfs.write.parent_turn"]
            + groups["dfs.write.peer_capacity"]
        )
        held = {name: groups["dfs.write." + name + "_held"] for name in ("permit", "lane", "checkout")}
        if groups["dfs.write.exchange"] and not all(held.values()):
            issues.append(f"incomplete owner hold intervals for {rpc}")
        dispatch = dispatch_intervals(groups, workers, held, rpc, issues)
        peer = groups["dfs.write.exchange"] or groups["dfs.metadata.authority"]
        storage = groups["dfs.write.prepare_content"]
        attributable = all(
            s.get("rpc_request_id") == rpc
            for s in workers
            + scheduler
            + other
            + peer
            + groups["dfs.write.dispatch"]
            + storage
            + list(itertools.chain.from_iterable(held.values()))
        )
        if not workers or len(scheduler) < len(workers) or not attributable:
            issues.append(f"incomplete owner worker or admission coverage for {rpc}")
            continue
        # Baseline has no pre-storage span. For both builds measure from
        # the last worker exit before each detached preparation to its start.
        # Subsumed timers (including the explicit pre-storage timer) must
        # not be charged twice to the same caller.
        gaps = []
        for store in storage:
            start = store["start_ns"]
            ends = [
                w["start_ns"] + w["duration_ns"] for w in workers if w["start_ns"] + w["duration_ns"] <= start
            ]
            if not ends:
                issues.append(f"no worker before detached storage for {rpc}")
                continue
            gaps.append({"start_ns": max(ends), "duration_ns": start - max(ends)})
        waited = sorted((s["start_ns"], s["start_ns"] + s["duration_ns"]) for s in scheduler + other + gaps)
        total = last = 0
        for start, end in waited:
            total += max(0, end - max(start, last))
            last = max(last, end)
        rows.append(
            {
                "node": server["node"],
                "process": server["process"],
                "rpc": rpc,
                "browser_rpc": root["rpc_request_id"],
                "browser_process": root["process"],
                "server": server,
                "workers": workers,
                "held": held,
                "scheduler": scheduler,
                "pre_storage": gaps,
                "other_waits": other,
                "rounds": peer,
                "dispatch": dispatch,
                "wait_ns": total,
            }
        )
    if collections.Counter(r["node"] for r in rows) != expected:
        issues.append("primary coverage differs from the recorded shard layout")
    return rows


def trace_stats(capture, report, expected_by_node, primaries):
    issues = list(report["issues"])
    roots = collections.Counter(s["node"] for s in report["spans"] if s["stage"] == "dfs.browser.write")
    if roots != expected_by_node:
        issues.append(f"wrong originating roots {roots}, expected {expected_by_node}")
    owners = owner_intervals(report, primaries, issues)
    save(capture / "owner-intervals.json", owners)
    capacity = trace_events(capture, report)
    values = []

    def key(row):
        return row["node"], tuple(row["process"])

    for (node, process), group in itertools.groupby(sorted(owners, key=key), key):
        group = list(group)
        workers = [s for r in group for s in r["workers"]]
        rounds = [s for r in group for s in r["rounds"]]
        holds = {
            "peak_" + name: peak(spans) if (spans := [s for r in group for s in r["held"][name]]) else None
            for name in ("permit", "lane", "checkout")
        }
        values.append(
            {
                "node": node,
                "process": process,
                **capacity.get((node, process), {}),
                "owner_count": len(group),
                "peak_workers": peak(workers),
                **holds,
                "worker_stage": ", ".join(sorted({s["stage"] for s in workers})),
                "peak_exchange": peak(rounds) if rounds else None,
                "dispatched": sum(r["dispatch"] is not None for r in group),
                "earliest_rpc_after_release_us": min(
                    (r["dispatch"]["first_rpc_after_release_ns"] / 1000 for r in group if r["dispatch"]),
                    default=None,
                ),
                "peer_stage": ", ".join(sorted({s["stage"] for s in rounds})) or None,
                "wait_ms": sum(r["wait_ns"] for r in group) / 1e6,
                "pre_storage_ms": sum(s["duration_ns"] for r in group for s in r["pre_storage"]) / 1e6,
                "wait_samples": len(group),
            }
        )
    return {
        "complete": report["complete"] and not issues,
        "roots": report["root_count"],
        "joined_rpcs": report["joined_rpcs"],
        "owners": len(owners),
        "issues": issues,
        "nodes": values,
    }


class Cluster:
    def __init__(self, args, name, root):
        self.name, self.root = name, root / name
        self.project = getattr(args, name)
        require(re.fullmatch("[a-z0-9][a-z0-9_-]*", self.project), "unsafe project")
        binary = getattr(args, name + "_binary").resolve()
        self.revision = getattr(args, name + "_revision")
        self.run = latency.acceptance.Acceptance(
            argparse.Namespace(project=self.project, binary=binary, artifacts=self.root, profile="debug")
        )
        self.root.mkdir(exist_ok=True)
        self.nodes = {}
        self.retention = {}
        self.setup_probes = []
        self.bases = {}

    def layout(self):
        diag = json.loads(self.run.probe("node1", "shard-layout"))["diagnostics"]
        _, errors = latency.metadata_membership({"diagnostics": diag})
        return {s["lane"]: s for s in diag["shards"]}, errors + diag["pending_handoff_keys"]

    def identity(self, medium, client_hash):
        self.resources = RESOURCES["sample_reused_nodes"](self.project)
        save(self.root / "resources-before.json", self.resources)
        self.run.verify_processes("initial")
        self.run.verify_observe()
        for alias in NODES:
            container = f"{self.project}-{alias}-1"
            if alias in ("node1", "node2", "node5", "node6"):
                raw = self.run.run(
                    f"{alias}-client",
                    [
                        "docker",
                        "exec",
                        container,
                        "bash",
                        "-o",
                        "pipefail",
                        "-c",
                        'dd if="$1" bs=1M iflag=nocache status=none | sha256sum',
                        "_",
                        CLIENT,
                    ],
                )
                require(raw.decode().split()[0] == client_hash, f"client mismatch on {alias}")
            mount = json.loads(
                self.run.run(alias + "-volume", ["docker", "inspect", "-f", "{{json .Mounts}}", container])
            )
            volume = next(v["Name"] for v in mount if v["Destination"] == "/data")
            details = json.loads(self.run.run(alias + "-storage", ["docker", "volume", "inspect", volume]))[0]
            actual = "tmpfs" if (details.get("Options") or {}).get("type") == "tmpfs" else "durable"
            require(actual == medium, f"{volume} is {actual}")
            self.nodes[alias] = json.loads(self.run.probe(alias, "shard-layout"))["diagnostics"]["node"]
        require(len(set(self.nodes.values())) == 6, "expected six distinct processes")
        for shard, path in zip(("root", "services", "users"), ("/", "/services", "/users")):
            self.run.cli("node1", f"{shard}-retention", "dfs", "history", "retention", path, "--json")
            self.retention[shard] = f"{self.run.index:03d}-{shard}-retention.stdout"
        save(self.root / "clients.json", PROFILE["container_clients"](self.project, self.nodes))
        save(self.root / "nodes.json", self.nodes)
        return {
            "nodes": self.nodes,
            "project": self.project,
            "source": self.revision,
            "sha256": self.run.binary_hash,
            "setup_probes": self.setup_probes,
        }

    def seed(self, policy, shards):
        self.bases = {}
        for shard in shards:
            label = f"{policy}-{shard}-setup"
            cmd = ["sinomo", "test", "run", "cluster.dfs.write-latency", "--require-cluster", "--json"]
            for name, value in {
                "replication": policy,
                "base": latency.BASES[shard],
                "iterations": 1,
                "warmup-iterations": 0,
                "payload-bytes": 4096,
                "max-p95-us": 100000,
                "retain-fixture": "true",
            }.items():
                cmd.extend(["--param", f"{name}={value}"])
            stem = self.root / f"{self.run.index + 1:03d}-{label}"
            try:
                raw = self.run.run(
                    label,
                    [*self.run.compose, "exec", "-T", "node1", *latency.bounded_probe_command(cmd, 120)],
                    timeout=135,
                )
            except RuntimeError:
                timing = read(stem.with_suffix(".timing.json"))
                if timing["returncode"] != 2:
                    raise
                raw = stem.with_suffix(".stdout").read_bytes()
            case = {"replication_scenario": policy, "origin": "node1", "shard": shard}
            probe = latency.record_probe_evidence(case, raw)
            save(self.root / (label + ".json"), case)
            self.setup_probes.append(fixture_probe_summary(label, case))
            require(
                latency.probe_failure_allows_continuation(case, 1, 0),
                f"no verified {policy}/{shard} fixture on {self.project}",
            )
            self.bases[shard] = case["base"]
            print(self.project, label, probe["status"], flush=True)
        deadline = time.monotonic() + 120
        while True:
            layout, issues = self.layout()
            if not issues:
                break
            require(time.monotonic() < deadline, f"membership not converged: {issues}")
            time.sleep(1)
        save(self.root / (policy + "-layout.json"), layout)
        return layout

    def measure(self, row, cfg, trace):
        job = self.root / row["case"]
        job.mkdir()
        save(job / "config.json", cfg)
        if cfg["operation"] == "create":
            invoke(job, cfg, "prepare")
        layout, issues = self.layout()
        require(not issues, f"unstable membership: {issues}")
        row["layout"] = layout
        row["retention"] = self.retention
        for node in sorted({layout[s]["primary_node_id"] for s in cfg["shards"]}):
            alias = next(a for a, n in self.nodes.items() if n == node)
            snapshot = json.loads(
                self.run.cli(alias, row["case"] + "-before-" + alias, "dfs", "status", "--json")
            )
            save(job / (alias + "-status.json"), snapshot)
            sequences = {
                record["shard_id"]: record["journal_last_sequence"]
                for record in snapshot.get("metadata_shards", [])
            }
            for shard in set(cfg["shards"]):
                if layout[shard]["primary_node_id"] == node:
                    row.setdefault("initial_sequences", {})[shard] = sequences.get(layout[shard]["shard_id"])

        if trace:
            capture = job / "capture"
            cmd = [
                sys.executable,
                str(ROOT / "scripts/debug/capture-performance.py"),
                "--buffered",
                "--minimum-capacity",
                "32768",
                "--nodes",
                *self.nodes.values(),
                "--clients-file",
                str(self.root / "clients.json"),
                "--output",
                str(capture),
                "--source-revision",
                self.revision,
                "--binary-sha256",
                self.run.binary_hash,
                "--profile",
                "debug",
                "--duration-seconds",
                "90",
                "--rpc-timeout",
                "30",
                "--",
                sys.executable,
                str(Path(__file__).resolve()),
                "--workload",
                str(job),
            ]
            save(job / "capture-command.json", cmd)
            with (job / "capture.log").open("wb") as log:
                rc = subprocess.run(cmd, check=False, stdout=log, stderr=log).returncode
                require(
                    read(capture / "manifest.json")["workload_exit_code"] == 0,
                    f"capture workload failed at {job}",
                )
                rr = subprocess.run(
                    [
                        sys.executable,
                        str(ROOT / "scripts/debug/report-performance.py"),
                        str(capture),
                        "--root-stage",
                        "dfs.browser.write",
                        "--expected-roots",
                        str(row["total"]),
                    ],
                    check=False,
                    stdout=log,
                    stderr=log,
                ).returncode
            roots = {
                self.nodes[origin]: len(lanes) * cfg["per_writer"] for origin, lanes in cfg["origins"].items()
            }
            primaries = collections.Counter()
            for shard in cfg["shards"]:
                primaries[layout[shard]["primary_node_id"]] += cfg["per_writer"]
            stats = trace_stats(capture, read(capture / "workload.json"), roots, primaries)
            stats["complete"] &= rc == rr == 0
            row["trace"] = stats
        else:
            invoke(job, cfg, "write")
        invoke(job, cfg, "verify")
        result = reduce_batch(job, cfg, self.nodes)
        after, issues = self.layout()
        require(
            not issues and all(layout[s] == after[s] for s in cfg["shards"]),
            f"membership changed during {job}",
        )
        # A shared replica assignment alone does not prove that writes
        # from two shards used the same node's content store.
        result.update(placement_summary(result["samples"], layout))
        save(job / "result.json", result)
        row.update({key: value for key, value in result.items() if key != "samples"})
        row["verified"] = True
        print(
            self.name,
            row["case"],
            row["count"],
            round(row["writes_s"], 2),
            "writes/s",
            row["p95_us"],
            "us p95",
            flush=True,
        )


def render(root, result):
    lines = [
        "# Concurrent committed DFS writes",
        "",
        (
            f"Storage medium is {result['medium']}. Each writer sends distinct 4 KiB files. "
            "The timed interval includes production retries through the browser's committed RPC reply. "
            "Throughput uses the earliest start through the last finish. All origins share a Docker host wall clock. "
            "Each client records monotonic durations with a wall-clock drift check. "
            "Peak API bytes count the 4 KiB payloads of overlapping unreturned calls. "
            "Warmups and diagnostic captures appear as separate batches and are excluded from sustained samples. "
            "Each operation has separate readback and policy verification from the opposite segment. "
            "The serial 100 ms p95 gate is reported by the ordinary matrix. These paired samples measure throughput."
        ),
        "",
        f"Shared client SHA-256 `{result['client_hash']}`",
        "",
    ]
    for build, source in result["identity"].items():
        lines += [
            f"* {build} uses `{source['source']}` and binary `{source['sha256']}` on {source['project']}."
        ]
    lines += [
        "",
        "## Container memory",
        "",
        "Cgroup peaks include startup, daemons, file cache, client probes, and verification.",
        "",
    ]
    lines += tables.table(
        ["Build", "Node", "Peak MiB", "Limit MiB"],
        [
            [
                build,
                node,
                src["peak_bytes"][node] / 2**20 if "peak_bytes" in src else None,
                RESOURCES["NODE_LIMIT"] / 2**20,
            ]
            for build, src in result["identity"].items()
            for node in NODES
        ],
    )
    lines += [
        "",
        "## Fixture setup probes",
        "",
        (
            "Each setup probe creates one file and overwrites it once with no warmup. "
            "A correct directory remains usable when the setup probe misses its timing target. "
            "The setup verdicts below are separate from the paired write and trace checks and the full serial matrix."
        ),
        "",
    ]
    lines += tables.table(
        ["Build", "Fixture", "Correct", "Create µs", "Overwrite µs", "Target µs", "Setup verdict"],
        [
            [
                build,
                f"[{item['label']}]({build}/{item['label']}.json)",
                item["correctness"],
                item["create_p95_us"],
                item["overwrite_p95_us"],
                item["target_us"],
                item["status"],
            ]
            for build, identity in result["identity"].items()
            for item in identity.get("setup_probes", [])
        ],
    )
    lines += ["", "## Acceptance and throughput", ""]
    rows, coverage, waits, layouts, copies = [], [], [], [], []
    for row in result["rows"]:
        case = row["case"]
        path = row["build"] + "/" + case
        label = f"[{case}]({path}/result.json)" if row.get("verified") else case
        rows.append(
            [
                row["build"],
                label,
                row["writers"],
                row["total"],
                row.get("count"),
                row.get("errors"),
                row.get("timeouts"),
                row.get("writes_s"),
                row.get("average_in_flight"),
                row.get("peak_api_payload_bytes"),
                *[
                    row.get(key, 0) / 1000 if key in row else None
                    for key in ("p50_us", "p95_us", "p99_us", "max_us")
                ],
                row.get("verified", False),
            ]
        )
        if row.get("layout"):
            aliases = {node: alias for alias, node in result["identity"][row["build"]]["nodes"].items()}
            shared = row.get("shared_holders")
            copies.append(
                [
                    row["build"],
                    label,
                    row.get("count"),
                    row.get("files_on_primary"),
                    row.get("files_outside_write_set"),
                    (", ".join(aliases[n] for n in shared) or "none")
                    if shared is not None
                    else "single shard"
                    if row.get("verified")
                    else None,
                ]
            )
            for shard, seq in row.get("initial_sequences", {}).items():
                record = row["layout"][shard]
                layouts.append(
                    [
                        row["build"],
                        label,
                        shard,
                        seq,
                        aliases[record["primary_node_id"]],
                        record["epoch"],
                        ", ".join(aliases[n] for n in record["write_set"]),
                        f"[history]({row['build']}/" + row.get("retention", {}).get(shard, "") + ")",
                    ]
                )
        if row["kind"] == "trace":
            trace = row.get("trace") or {}
            link = (
                f"[{case}]({path}/capture/WORKLOAD.md) · [phases]({path}/capture/PHASES.md)"
                if trace
                else case
            )
            coverage.append(
                [
                    row["build"],
                    link,
                    row["total"],
                    trace.get("roots"),
                    trace.get("joined_rpcs"),
                    trace.get("complete", False),
                    ", ".join(trace.get("issues", [])) or row.get("error") or "",
                ]
            )
            for node in trace.get("nodes", []):
                names = result["identity"][row["build"]]["nodes"]
                alias = next(n for n, key in names.items() if key == node["node"])
                waits.append(
                    [
                        row["build"],
                        link,
                        alias,
                        node["peak_workers"],
                        node.get("peak_permit"),
                        node.get("peak_lane"),
                        node.get("peak_checkout"),
                        node["peak_exchange"],
                        node["peer_stage"],
                        node["dispatched"],
                        node["earliest_rpc_after_release_us"],
                        node["wait_ms"],
                        node["pre_storage_ms"],
                        f"[{node['owner_count']}]({path}/capture/owner-intervals.json)",
                        *[
                            node.get(k)
                            for k in ("active_writes", "queued_writes", "reserved_calls", "in_flight_bytes")
                        ],
                    ]
                )
    lines += tables.table(
        [
            "Build",
            "Batch",
            "Writers",
            "Requested",
            "Completed",
            "Errors",
            "Timeouts",
            "Writes/s",
            "Mean in flight",
            "Peak API payload B",
            "p50 ms",
            "p95 ms",
            "p99 ms",
            "Max ms",
            "Verified",
        ],
        rows,
    )
    lines += [
        "",
        "## Initial primary shard state",
        "",
        (
            "Sequence is the last journal slot before the batch. Each result links to the "
            "observed current locations and exact placement source for every verified file."
        ),
        "",
    ]
    lines += tables.table(
        ["Build", "Batch", "Shard", "Sequence", "Primary", "Epoch", "Write set", "Retention"], layouts
    )
    lines += [
        "",
        "## Locations on readback",
        "",
        (
            "The opposite segment observed these current locations after the timed batch. "
            "A repaired copy may be present. No location observation substitutes for the commit's holder evidence."
        ),
        "",
    ]
    lines += tables.table(
        [
            "Build",
            "Batch",
            "Verified files",
            "On primary",
            "With an outside copy",
            "Nodes holding files of both shards",
        ],
        copies,
    )
    lines += [
        "",
        "## Process windows, stages and I/O",
        "",
        (
            "The workload links include per-process stage distributions, local I/O, node windows, "
            "replica traffic and coverage. Each peak uses a single process clock. "
            "Admission totals sum per-caller unions of scheduler, turn, and pre-storage waits. "
            "The gap from the preceding worker exit to detached content work uses the same process clock. "
            "Separate callers can wait at the same time. "
            "The worker interval uses dfs.write.worker_held when available. On older binaries it uses "
            "dfs.message.work, whose lifetime can include inherited work. The unentered hold spans end "
            "on actual release even when a peer task retains its parent context. "
            "A peer interval is the detached wait when present and the synchronous authority call otherwise. "
            "For detached calls, each launch and wait must be outside this request's worker, permit, lane and "
            "checkout holds. The reported gap runs from the last of those releases to the first outgoing "
            "replica RPC. Older builds lack the dispatch and release markers. "
            "Active counts occupied staging places, including a place waiting to plan a sibling create. "
            "Queued writes are waiting for a place. Both counts are sampled per shard at admission. "
            "Peak rounds counts overlapping peer waits. Peer reservations include "
            "hedge slots and conservative payload budgets across this primary's shards."
        ),
        "",
    ]
    lines += tables.table(
        [
            "Build",
            "Batch",
            "Node",
            "Peak workers",
            "Peak shard permits",
            "Peak lanes",
            "Peak checkouts",
            "Peak rounds",
            "Peer stage",
            "Detached owners",
            "Minimum release to RPC µs",
            "Admission total ms",
            "Of which before storage ms",
            "Primary RPCs",
            "Peak active",
            "Peak queued",
            "Peak reserved calls",
            "Peak in-flight budget B",
        ],
        waits,
    )
    lines += [
        "",
        "## Trace coverage",
        "",
        "Joins use span ancestry and exact RPC identities. Missing and censored measurements are retained.",
        "",
    ]
    lines += tables.table(
        ["Build", "Batch", "Expected roots", "Observed", "Joined RPCs", "Complete", "Issues"], coverage
    )
    for error in result.get("errors", []):
        lines += ["", f"Failure in `{error}`"]
    (root / "REPORT.md").write_text("\n".join(lines) + "\n")
    save(root / "report.json", result)


def count_failures(job):
    errors = timeouts = 0
    paths = list(job.glob("write-*.exit"))
    incomplete = not paths
    for path in paths:
        code = read(path)
        if code in (124, 137, "timeout"):
            timeouts += 1
        try:
            lanes = read(path.with_suffix(".stdout"))["diagnostics"]["lanes"]
            for lane in lanes:
                for sample in lane["samples"]:
                    err = sample["error"]
                    if err is not None:
                        if "timeout" in err.lower() or "deadline" in err.lower():
                            timeouts += 1
                        else:
                            errors += 1
        except (OSError, ValueError, KeyError, TypeError):
            # An interrupted remote invocation can have unknown effects.
            incomplete = True
    return (None, timeouts or None) if incomplete else (errors, timeouts)


def compare(args):
    root = args.artifacts.resolve()
    root.mkdir(parents=True, exist_ok=False)
    with args.candidate_binary.open("rb") as f:
        client_hash = hashlib.file_digest(f, "sha256").hexdigest()
    result = {
        "schema": "sinomo.dfs-write-concurrency.v1",
        "medium": args.medium,
        "client_hash": client_hash,
        "identity": {},
        "rows": [],
        "errors": [],
        "passed": False,
        "reverse": args.reverse,
        "profile": "debug",
        "trace": True,
        "cpu_profile": False,
        "command": sys.argv,
        "revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
    }
    for source in [
        Path(__file__),
        ROOT / "docker/profile-dfs-writes.py",
        ROOT / "docker/measure-dfs-write-latency.py",
        ROOT / "scripts/debug/report-performance.py",
        ROOT / "scripts/debug/capture-performance.py",
        ROOT / "docker/verification_report.py",
        ROOT / "docker/runtime_resources.py",
        ROOT / "docker/test-file-history.py",
    ]:
        shutil.copyfile(source, root / source.name)
    (root / "source.patch").write_bytes(
        subprocess.check_output(["git", "diff", "HEAD", "--binary"], cwd=ROOT)
    )
    pair = [Cluster(args, name, root) for name in ("baseline", "candidate")]
    if args.reverse:
        pair.reverse()
    try:
        for cluster in pair:
            result["identity"][cluster.name] = cluster.identity(args.medium, client_hash)
        for policy in args.policies:
            selected = list(latency.BASES) if "spread" in args.shapes else ["root"]
            layouts = [c.seed(policy, selected) for c in pair]
            spread = ["root", "services"]
            if "spread" in args.shapes:
                # Maximize actual common authority/replica membership across
                # both projects. The layouts and placements remain evidence.
                def shared(shards, layouts=layouts):
                    a, b = shards
                    return sum(
                        10 * (s[a]["primary_node_id"] == s[b]["primary_node_id"])
                        + len(set(s[a]["write_set"]) & set(s[b]["write_set"]))
                        for s in layouts
                    )

                spread = max(itertools.combinations(selected, 2), key=shared)
            batches = [("warm", "same", 2, 8, 0)]
            for shape in args.shapes:
                for n in args.writers:
                    if shape != "same" and n == 1:
                        continue
                    for repetition in range(args.repeats):
                        batches.append(("sample", shape, n, args.samples, repetition))
                    if args.trace_samples:
                        batches.append(("trace", shape, n, args.trace_samples, 0))
            for kind, shape, n, total, repetition in batches:
                tag = uuid.uuid4().hex
                shards = [spread[i % 2] if shape == "spread" else "root" for i in range(n)]
                callers = ["node5" if args.origin == "node5" else "node1"] * n
                if n == 8 and not args.single_route:
                    callers[4:] = ["node6" if args.origin == "node5" else "node2"] * 4
                for op in ("create", "overwrite"):
                    case = f"{policy}-{shape}-{n}-{kind}-{repetition}-{op}"
                    for cluster in pair:
                        origins = {}
                        for writer, (alias, shard) in enumerate(zip(callers, shards, strict=True)):
                            origins.setdefault(alias, []).append(f"{writer}:{cluster.bases[shard]}")
                        cfg = {
                            "origins": origins,
                            "project": cluster.project,
                            "operation": op,
                            "batch": tag,
                            "policy": policy,
                            "shards": shards,
                            "shape": shape,
                            "per_writer": total // n,
                            "peer": latency.PEERS[args.origin],
                        }
                        row = {
                            "build": cluster.name,
                            "case": case,
                            "origin": args.origin,
                            "policy": policy,
                            "writers": n,
                            "operation": op,
                            "shape": shape,
                            "total": total,
                            "kind": kind,
                            "round": repetition,
                            "load": os.getloadavg(),
                            "started_ns": time.time_ns(),
                        }
                        result["rows"].append(row)
                        try:
                            cluster.measure(row, cfg, kind == "trace")
                        except Exception as error:
                            row["error"] = str(error)
                            raise
                        finally:
                            row["errors"], row["timeouts"] = count_failures(cluster.root / case)
                            render(root, result)
                pair.reverse()
        for cluster in pair:
            cluster.run.verify_processes("final")
            final = RESOURCES["sample_reused_nodes"](cluster.project)
            save(cluster.root / "resources-after.json", final)
            # Reuse the harness check of all six container IDs, start
            # ticks and cgroup identities. No change of generation allowed.
            RESOURCES["reused_anonymous_credit"](cluster.resources, final)
            result["identity"][cluster.name]["peak_bytes"] = {
                alias: int(node["effective_limits_and_events"]["memory.peak"])
                for alias, node in final.items()
            }
        result["passed"] = all(
            row.get("verified") and (row["kind"] != "trace" or row["trace"]["complete"])
            for row in result["rows"]
        )
    except Exception as error:
        result["errors"].append(str(error))
        raise
    finally:
        render(root, result)
    return 0 if result["passed"] else 2


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "--workload":
        job = Path(sys.argv[2])
        invoke(job, read(job / "config.json"), "write")
        return 0
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("baseline", "candidate"):
        p.add_argument("--" + name, required=True, help="existing Docker Compose project")
        p.add_argument("--" + name + "-binary", type=Path, required=True)
        p.add_argument("--" + name + "-revision", required=True)
    p.add_argument("--artifacts", type=Path, required=True)
    p.add_argument("--medium", choices=["tmpfs", "durable"], required=True)
    p.add_argument("--reverse", action="store_true")
    p.add_argument("--origin", choices=list(latency.PEERS), default="node5")
    p.add_argument("--writers", nargs="+", type=int, choices=[1, 2, 4, 8], default=[1, 2, 4, 8])
    p.add_argument("--single-route", action="store_true", help="diagnose browser admission separately")
    p.add_argument("--policies", nargs="+", choices=list(latency.POLICIES), default=list(latency.POLICIES))
    p.add_argument(
        "--shapes", nargs="+", choices=["same", "separate", "spread"], default=["same", "separate", "spread"]
    )
    p.add_argument("--samples", type=int, default=96)
    p.add_argument("--trace-samples", type=int, default=8)
    p.add_argument("--repeats", type=int, default=1)
    args = p.parse_args()
    if not __debug__ or os.environ.get("SINOMO_TEST_CPU_PROFILE") == "1":
        p.error("run without Python optimization or optional CPU sampling")
    if args.baseline == args.candidate or args.repeats < 1 or args.samples < 1 or args.trace_samples < 0:
        p.error("expected two projects and positive sample and repeat counts")
    for selected in (args.policies, args.writers, args.shapes):
        if len(set(selected)) != len(selected):
            p.error("duplicate selections")
    for total in (args.samples, args.trace_samples):
        if any(total % n or total // n > 512 for n in args.writers):
            p.error("each batch needs an equal, bounded count per writer")
    return compare(args)


if __name__ == "__main__":
    raise SystemExit(main())
