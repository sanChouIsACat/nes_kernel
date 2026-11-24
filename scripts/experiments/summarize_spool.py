#!/usr/bin/env python3

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Summarizes a metrics spool (`<spool>/<node>/*.jsonl`) into the numbers the experiments report.

The spool is what the NES sidecar appends and what LogTail ships to SLS; this script reads the local copy, so a run
can be summarized without SLS. It is intentionally read-only and dependency-free.

Examples:
    summarize_spool.py --spool /var/log/nes-experiments --format json
    summarize_spool.py --spool /var/log/nes-experiments --format csv --out tasks.csv
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

# `OperatorId`'s invalid value; summary payment rows carry it instead of an operator id.
INVALID_OPERATOR_ID = 0
NANOSECONDS_PER_MILLISECOND = 1_000_000.0


def load_jsonl(path: Path) -> list[dict]:
    """Reads one spool file. A missing file is not an error: not every experiment emits every record kind."""
    if not path.exists():
        return []

    records: list[dict] = []
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            line = line.strip()
            if line:
                records.append(json.loads(line))
    return records


def percentile(values: list[float], fraction: float) -> float:
    """Nearest-rank percentile; `fraction` is in (0, 1]."""
    if not values:
        return 0.0
    if not 0.0 < fraction <= 1.0:
        raise ValueError("fraction must be in (0, 1]")

    ordered = sorted(values)
    rank = max(1, math.ceil(fraction * len(ordered)))
    return ordered[min(rank - 1, len(ordered) - 1)]


def summarize(spool: Path) -> dict:
    """Aggregates every spool file of every node into one JSON-serializable summary."""
    nodes: list[dict] = []
    tasks: dict[str, dict] = {}
    pipelines: dict[str, dict] = {}
    placement: dict[str, dict] = {}
    payments: dict[str, dict] = {}
    operator_money: dict[str, float] = defaultdict(float)
    losses: dict[str, dict] = {}

    for node_directory in sorted(path for path in spool.iterdir() if path.is_dir()):
        nodes.extend(load_jsonl(node_directory / "node.jsonl"))

        task_records = load_jsonl(node_directory / "task.jsonl")
        pipeline_records = load_jsonl(node_directory / "pipeline.jsonl")
        placement_records = load_jsonl(node_directory / "placement.jsonl")
        payment_records = load_jsonl(node_directory / "payment.jsonl")
        loss_records = load_jsonl(node_directory / "loss.jsonl")

        online_by_query_and_node: dict[tuple[str, int], list[float]] = defaultdict(list)
        exec_by_query_and_node: dict[tuple[str, int], float] = defaultdict(float)
        exec_by_pipeline: dict[tuple[str, int, int], float] = defaultdict(float)
        tuples_by_query_and_node: dict[tuple[str, int], int] = defaultdict(int)
        task_count_by_query_and_node: dict[tuple[str, int], int] = defaultdict(int)
        for record in task_records:
            key = (record["queryId"], record["nodeId"])
            online_by_query_and_node[key].append(record["onlineNs"] / NANOSECONDS_PER_MILLISECOND)
            tuples_by_query_and_node[key] += record.get("tuples", 0)
            task_count_by_query_and_node[key] += 1
            exec_ms = record["execNs"] / NANOSECONDS_PER_MILLISECOND
            exec_by_query_and_node[key] += exec_ms
            exec_by_pipeline[(record["queryId"], record["nodeId"], record["pipelineId"])] += exec_ms

        for (query, node), online in online_by_query_and_node.items():
            key = f"{query}|{node}"
            tasks[key] = {
                "query": query,
                "node": node,
                "tasks": task_count_by_query_and_node[(query, node)],
                "tuples": tuples_by_query_and_node[(query, node)],
                "online_ms_p50": round(percentile(online, 0.50), 3),
                "online_ms_p99": round(percentile(online, 0.99), 3),
                "exec_total_ms": round(exec_by_query_and_node[(query, node)], 3),
            }

        operators_by_pipeline = {
            (record["queryId"], record["nodeId"], record["pipelineId"]): record.get("operatorIds", [])
            for record in pipeline_records
        }
        for (query, node, pipeline_id), exec_ms in exec_by_pipeline.items():
            tasks_key = f"{query}|{node}"
            key = f"{tasks_key}|{pipeline_id}"
            pipelines[key] = {
                "query": query,
                "node": node,
                "pipeline": pipeline_id,
                "operator_ids": operators_by_pipeline.get((query, node, pipeline_id), []),
                "exec_total_ms": round(exec_ms, 3),
            }

        phases: dict[tuple[str, str], list[float]] = defaultdict(list)
        for record in placement_records:
            phases[(record["queryId"], record["phase"])].append(record["durationNs"] / NANOSECONDS_PER_MILLISECOND)
        for (query, phase), durations in phases.items():
            placement[f"{query}|{phase}"] = {
                "query": query,
                "phase": phase,
                "count": len(durations),
                "median_ms": round(percentile(durations, 0.5), 3),
                "total_ms": round(sum(durations), 3),
            }

        seen_workers: dict[str, str] = {}
        for record in payment_records:
            query = record["queryId"]
            if record["operatorId"] == INVALID_OPERATOR_ID:
                key = f"{query}|{record['worker']}"
                seen_workers[key] = record["worker"]
                payments[key] = {
                    "query": query,
                    "worker": record["worker"],
                    "node_total": record.get("nodeTotal", 0.0),
                    "unit_reward": record.get("unitReward", 0.0),
                    "allocated_compute": record.get("allocatedCompute", 0),
                    "alpha_reported": record.get("alphaReported", 0.0),
                    "payment_ms": record.get("paymentMs", 0.0),
                }
            else:
                operator_money[f"{query}|{record['operatorId']}"] += record.get("money", 0.0)

        for record in loss_records:
            key = str(record.get("nodeId", node_directory.name))
            losses[key] = {
                "node": record.get("nodeId", node_directory.name),
                "dropped": record.get("dropped", 0),
                "overwritten": record.get("overwritten", 0),
            }

    return {
        "nodes": nodes,
        "tasks": tasks,
        "pipelines": pipelines,
        "placement": placement,
        "payments": payments,
        "operator_money": {key: round(value, 6) for key, value in operator_money.items()},
        "losses": losses,
    }


def to_rows(summary: dict) -> list[dict]:
    """Flattens the task summary into CSV-friendly rows."""
    return [summary["tasks"][key] for key in sorted(summary["tasks"])]


def write_csv(rows: list[dict], stream) -> None:
    if not rows:
        return
    columns = ["query", "node", "tasks", "tuples", "online_ms_p50", "online_ms_p99", "exec_total_ms"]
    stream.write(",".join(columns) + "\n")
    for row in rows:
        stream.write(",".join(str(row[column]) for column in columns) + "\n")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--spool", type=Path, required=True, help="root of the metrics spool")
    parser.add_argument("--format", choices=("json", "csv"), default="json")
    parser.add_argument("--out", type=Path, help="write here instead of stdout")
    args = parser.parse_args(argv)

    if not args.spool.is_dir():
        parser.error(f"spool directory does not exist: {args.spool}")

    summary = summarize(args.spool)
    stream = args.out.open("w", encoding="utf-8") if args.out else sys.stdout
    try:
        if args.format == "json":
            json.dump(summary, stream, indent=2, sort_keys=True)
            stream.write("\n")
        else:
            write_csv(to_rows(summary), stream)
    finally:
        if args.out:
            stream.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
