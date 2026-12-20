"""Alternate independent binaries and retain every trial and phase ledger."""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess

parser = argparse.ArgumentParser()
parser.add_argument("--before", required=True)
parser.add_argument("--after", required=True)
parser.add_argument("--output", required=True)
parser.add_argument("--rounds", type=int, default=256)
parser.add_argument("--pairs", type=int, default=4)
parser.add_argument("--control-pairs", type=int, default=2)
args = parser.parse_args()
root = Path(args.output).resolve()
root.mkdir(parents=True, exist_ok=False)
trials = []
for queries, pairs in [(4, args.pairs), (0, args.control_pairs)]:
    for pair in range(pairs):
        order = ["before", "after"] if pair % 2 == 0 else ["after", "before"]
        for position, version in enumerate(order):
            label = f"q{queries}-pair{pair + 1:02d}-{position + 1}-{version}"
            folder = root / label
            folder.mkdir()
            env = dict(os.environ, ETSDB_SCHEDULE_REPORT="1", ETSDB_SCHEDULE_ROUNDS=str(args.rounds), ETSDB_SCHEDULE_QUERIES=str(queries), ETSDB_SCHEDULE_DIAGNOSTICS="0", ETSDB_BENCH_LABEL=label, ETSDB_BENCH_OUTPUT_DIR=str(folder))
            binary = str(Path(getattr(args, version)).resolve())
            result = subprocess.run([binary, "-test.run=^TestCompactionScheduleReport/(cold_sparse|hot_append)/adaptive$", "-test.v", "-test.timeout=3m"], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding="utf-8")
            (folder / "run.txt").write_text(result.stdout, encoding="utf-8")
            if result.returncode:
                print(result.stdout, flush=True)
                raise RuntimeError(f"trial failed: {label}")
            report = json.loads((folder / "TestCompactionScheduleReport.json").read_text(encoding="utf-8"))
            assert report["Version"] == 2 and report["Label"] == label
            for run in report["Runs"]:
                for name in ("InitialTiming", "BackgroundTiming", "FinalTiming"):
                    t = run[name]
                    assert t["PhaseNanos"] + t["UnclassifiedNanos"] + t["CallOverheadNanos"] == t["WallNanos"]
                    assert t["UnclassifiedNanos"] >= 0 and t["CallOverheadNanos"] >= 0
                assert run["BackgroundTiming"]["Calls"] == args.rounds
                assert run["BackgroundTiming"]["WallNanos"] == run["MaintenanceNanos"]
                assert run["QueriesPerRound"] == queries
                t = run["BackgroundTiming"]
                print(f"{label} {run['Workload']} wall={t['WallNanos']/1e9:.4f}s encode={t['Phases']['Encode']/1e9:.4f}s scan={t['Phases']['ScanAndBuffer']/1e9:.4f}s other={t['UnclassifiedNanos']/1e9:.4f}s", flush=True)
            trials.append({"queries": queries, "pair": pair + 1, "position": position + 1, "version": version, "label": label, "report": report})
summary = []
for queries in (4, 0):
    for workload in ("cold_sparse", "hot_append"):
        group = [t for t in trials if t["queries"] == queries]
        rows = {v: [next(r for r in t["report"]["Runs"] if r["Workload"] == workload) for t in group if t["version"] == v] for v in ("before", "after")}
        for key in ("BackgroundWindows", "BackgroundRows", "BackgroundOutputBytes", "TotalWindows", "TotalRows", "TotalOutputBytes"):
            assert len({r[key] for runs in rows.values() for r in runs}) == 1, (queries, workload, key)
        entry = {"queries": queries, "workload": workload, "pairs": len(rows["before"])}
        for version in ("before", "after"):
            runs = rows[version]
            mean = lambda f: statistics.mean(f(r) for r in runs)
            entry[version] = {"wallMean": mean(lambda r: r["BackgroundTiming"]["WallNanos"]), "wallMedian": statistics.median(r["BackgroundTiming"]["WallNanos"] for r in runs), "wallMin": min(r["BackgroundTiming"]["WallNanos"] for r in runs), "wallMax": max(r["BackgroundTiming"]["WallNanos"] for r in runs), "internalMean": mean(lambda r: r["BackgroundTiming"]["InternalNanos"]), "unclassifiedMean": mean(lambda r: r["BackgroundTiming"]["UnclassifiedNanos"]), "overheadMean": mean(lambda r: r["BackgroundTiming"]["CallOverheadNanos"]), "phaseMean": {p: mean(lambda r, p=p: r["BackgroundTiming"]["Phases"][p]) for p in runs[0]["BackgroundTiming"]["Phases"]}, "resourceMean": {p: mean(lambda r, p=p: r["WorkloadResources"][p]) for p in runs[0]["WorkloadResources"]}}
        b, a = entry["before"], entry["after"]
        entry["delta"] = {"wall": a["wallMean"]-b["wallMean"], "phases": {p: a["phaseMean"][p]-b["phaseMean"][p] for p in a["phaseMean"]}, "unclassified": a["unclassifiedMean"]-b["unclassifiedMean"], "overhead": a["overheadMean"]-b["overheadMean"]}
        d = entry["delta"]
        assert abs(d["wall"] - sum(d["phases"].values()) - d["unclassified"] - d["overhead"]) < 1
        summary.append(entry)
(root / "summary.json").write_text(json.dumps({"rounds": args.rounds, "order": "AB BA AB BA (queries=4); AB BA (queries=0)", "trials": [{k: v for k, v in t.items() if k != "report"} for t in trials], "groups": summary}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
