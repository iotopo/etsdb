#!/usr/bin/env python3
"""Run Go benchmarks and write a Markdown report plus raw output."""

from __future__ import annotations

import argparse
import datetime as dt
import os
import platform
import re
import subprocess
from pathlib import Path


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("benchmark-reports"), help="report output directory")
    parser.add_argument("--benchtime", default="1s", help="Go benchmark time per case (for example 1s or 100x)")
    parser.add_argument("--count", type=int, default=3, help="number of runs per benchmark")
    parser.add_argument("--bench", default=".", help="regular expression selecting benchmarks")
    parser.add_argument("--packages", default="./...", help="Go package pattern")
    parser.add_argument("--summary", type=Path, help="optional Markdown summary path separate from raw benchmark output")
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[1]
    stamp = dt.datetime.now().astimezone().strftime("%Y%m%d-%H%M%S")
    out_dir = args.output if args.output.is_absolute() else root / args.output
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_path = out_dir / f"benchmark-{stamp}.txt"
    report_path = args.summary or (out_dir / f"benchmark-{stamp}.md")
    if not report_path.is_absolute():
        report_path = root / report_path
    report_path.parent.mkdir(parents=True, exist_ok=True)

    go_version = subprocess.run(["go", "version"], cwd=root, text=True, capture_output=True, check=True).stdout.strip()
    command = ["go", "test", args.packages, "-run", "^$", "-bench", args.bench,
               "-benchmem", f"-benchtime={args.benchtime}", f"-count={args.count}"]
    started = dt.datetime.now().astimezone()
    result = subprocess.run(command, cwd=root, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    finished = dt.datetime.now().astimezone()
    raw_path.write_text(result.stdout, encoding="utf-8")

    entries = []
    for line in result.stdout.splitlines():
        if line.startswith("Benchmark") and "\t" in line:
            cols = [c.strip() for c in line.split("\t") if c.strip()]
            if len(cols) >= 2:
                entries.append(cols)

    title = "多序列查询基准报告" if "MultiSeriesQuery" in args.bench else "Go 基准测试报告"
    md = [f"# {title}", "", f"- 时间：{started.isoformat(timespec='seconds')}",
          f"- 结束：{finished.isoformat(timespec='seconds')}", f"- 状态：{'成功' if result.returncode == 0 else '失败（退出码 ' + str(result.returncode) + '）'}",
          f"- Go：`{go_version}`", f"- 平台：`{platform.system()} {platform.release()} / {platform.machine()}`",
          f"- CPU：`{os.cpu_count() or 'unknown'}` logical CPUs", f"- 命令：`{' '.join(command)}`",
          "- IOPS：未采集；需要操作系统或磁盘设备计数器，Go benchmark 的 ns/op 不能代表物理磁盘 I/O。",
          ""]
    if entries:
        md += ["## 结果", "", "| Benchmark | ns/op | writes/s（样本） | queries/s | rows/s | unique series | B/op | allocs/op |",
               "|---|---:|---:|---:|---:|---:|---:|---:|"]
        for cols in entries:
            # Go emits benchmark name, iteration count, time, and optional memory metrics.
            name = cols[0]
            metrics = cols[2:]
            values = {m.split()[1]: m.split()[0] for m in metrics if len(m.split()) >= 2}
            try:
                ns_per_op = float(values.get("ns/op", "nan"))
            except ValueError:
                ns_per_op = float("nan")
            writes_per_second = "—"
            queries_per_second = "—"
            rows_per_second = "—"
            if "samples/s" in values:
                writes_per_second = f"{float(values['samples/s']):.3g}"
            elif ns_per_op > 0 and (name.startswith("BenchmarkWrite/") or name.startswith("BenchmarkPartitionWrite")):
                batch = re.search(r"batch=(\d+)", name)
                samples_per_op = int(batch.group(1)) if batch else 1
                writes_per_second = f"{samples_per_op * 1e9 / ns_per_op:.3g}"
            if ns_per_op > 0 and "Query" in name:
                queries_per_second = f"{1e9 / ns_per_op:.3g}"
                try:
                    rows_per_query = float(values.get("rows/query", "nan"))
                    if rows_per_query > 0:
                        rows_per_second = f"{rows_per_query * 1e9 / ns_per_op:.3g}"
                except ValueError:
                    pass
            md.append(f"| `{name}` | {values.get('ns/op', '—')} | {writes_per_second} | {queries_per_second} | {rows_per_second} | "
                      f"{values.get('unique_series', '—')} | {values.get('B/op', '—')} | {values.get('allocs/op', '—')} |")
        md.append("")
    else:
        md += ["## 结果", "", "没有解析到基准测试结果。请检查原始输出中的编译错误、测试失败或 benchmark 选择表达式。", ""]
    if "MultiSeriesQuery" in args.bench:
        md += ["## 口径与观察", "", "每个序列固定 1024 点，查询返回所有序列的全部点；rows/s 是每次查询行数乘以 queries/s。64 序列组的重复运行若有明显离散，应延长 benchtime 并在相同机器上复测。该基准不包含 tag 过滤、冷启动和并发写入。", ""]
    md += ["## 复现", "", "```sh", " ".join(command), "```", "",
           f"writes/s 和 queries/s 由 ns/op 及每次操作的数据点数换算；unique series 由基准工作负载显式报告，未提供时显示为 —。IOPS 需要外部系统计数器，本程序不把逻辑写操作冒充物理磁盘 I/O。每项基准重复 {args.count} 次，报告保留每次原始测量值，不汇总为均值或中位数。系统负载、CPU 调频和存储设备会影响结果；比较版本时应在相同机器、相同参数下重复运行。", ""]
    report_path.write_text("\n".join(md), encoding="utf-8")
    print(f"Report: {report_path}")
    print(f"Raw output: {raw_path}")
    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
