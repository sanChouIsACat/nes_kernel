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

"""Generates a NES topology YAML for the placement experiments.

The generated file contains the workers (`workers:`) and the optimizer section (`optimizer:`), including the
`experiment_metrics` block, so that E1/E2/C1/C2 can run against it unchanged. Sources, sinks and queries are
experiment-specific and stay in the query files.

Examples:
    generate_topology.py --stable-workers 5 --temporary-workers 2 --out topology.yaml
    generate_topology.py --stable-workers 8 --link-topology ring --out ring8.yaml
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from pathlib import Path

DEFAULT_SPOOL_DIRECTORY = "/var/log/nes-experiments"


@dataclass(frozen=True)
class NodeSpec:
    """One worker in the generated topology."""

    name: str
    ordinal: int
    kind: str
    alpha: float


def build_nodes(stable_workers: int, temporary_workers: int, alpha: float) -> list[NodeSpec]:
    """Stable workers get ordinals 1..N, temporary workers N+1..N+M."""
    nodes = [NodeSpec(name=f"worker-{index}", ordinal=index, kind="STABLE", alpha=1.0) for index in range(1, stable_workers + 1)]
    nodes.extend(
        NodeSpec(name=f"temp-{index}", ordinal=stable_workers + index, kind="TEMPORARY", alpha=alpha)
        for index in range(1, temporary_workers + 1)
    )
    return nodes


def build_links(
    nodes: list[NodeSpec],
    link_topology: str,
    link_bandwidth_mbps: float,
    temporary_bandwidth_mbps: float,
) -> dict[str, list[tuple[str, float]]]:
    """Returns `node name -> [(downstream name, bandwidth)]`.

    Stable workers are connected according to `link_topology`; every temporary worker reaches every stable worker at
    `temporary_bandwidth_mbps`. Temporary workers are never linked to each other: a temporary worker claims work from
    the baseline placement, it does not forward between temporary workers.
    """
    stable = [node for node in nodes if node.kind == "STABLE"]
    links: dict[str, list[tuple[str, float]]] = {node.name: [] for node in nodes}

    for node in stable:
        for peer in stable:
            if node is peer:
                continue
            if link_topology == "ring":
                index = stable.index(node)
                successor = stable[(index + 1) % len(stable)]
                if peer is not successor:
                    continue
            links[node.name].append((peer.name, link_bandwidth_mbps))

    for node in stable:
        for temporary in (node for node in nodes if node.kind == "TEMPORARY"):
            links[node.name].append((temporary.name, temporary_bandwidth_mbps))
            links[temporary.name].append((node.name, temporary_bandwidth_mbps))

    return links


def render(
    nodes: list[NodeSpec],
    links: dict[str, list[tuple[str, float]]],
    args: argparse.Namespace,
) -> str:
    """Renders the topology YAML. Kept hand-written so the output is stable and diffable."""
    lines = ["workers:"]
    for node in nodes:
        lines.append(f'  - host: "{node.name}:8080"')
        lines.append(f'    data_address: "{node.name}:9090"')
        lines.append(f"    max_operators: {args.max_operators}")
        lines.append(f"    node_kind: {node.kind}")
        lines.append(f"    energy_coefficient: {node.alpha}")
        downstream = links.get(node.name, [])
        if downstream:
            lines.append("    downstream:")
            for peer, bandwidth in downstream:
                lines.append(f'      - host: "{peer}:8080"')
                lines.append(f"        bandwidth: {bandwidth}")

    lines.append("optimizer:")
    lines.append(f"  placement_strategy: {args.placement_strategy}")
    lines.append(f"  beta: {args.beta}")
    lines.append(f"  alpha_bar: {args.alpha_bar}")
    lines.append(f"  bid_step: {args.bid_step}")
    lines.append("  experiment_metrics:")
    lines.append(f"    enabled: {'true' if args.metrics_enabled else 'false'}")
    lines.append(f"    spool_directory: {args.spool_directory}")
    lines.append("    node_id: coordinator")
    lines.append("    node_ordinal: 0")
    lines.append(f"    drain_interval_ms: {args.drain_interval_ms}")
    return "\n".join(lines) + "\n"


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--stable-workers", type=int, default=5, help="number of STABLE workers (default: 5)")
    parser.add_argument("--temporary-workers", type=int, default=2, help="number of TEMPORARY workers (default: 2)")
    parser.add_argument(
        "--link-topology",
        choices=("full-mesh", "ring"),
        default="full-mesh",
        help="how the stable workers are connected (default: full-mesh)",
    )
    parser.add_argument("--link-bandwidth-mbps", type=float, default=1000.0, help="bandwidth of a stable-stable link")
    parser.add_argument(
        "--temporary-bandwidth-mbps", type=float, default=100.0, help="bandwidth of a stable-temporary link"
    )
    parser.add_argument("--alpha", type=float, default=0.2, help="energy coefficient of every temporary worker")
    parser.add_argument("--max-operators", type=int, default=10000, help="max_operators per worker")
    parser.add_argument("--placement-strategy", choices=("MGPA", "DISTANCE_ILP"), default="MGPA")
    parser.add_argument("--beta", type=float, default=0.5, help="locality/cost weight of the placement objective")
    parser.add_argument("--alpha-bar", type=float, default=1.0, help="upper bound of the bid grid")
    parser.add_argument("--bid-step", type=float, default=0.1, help="step of the bid grid")
    parser.add_argument("--spool-directory", default=DEFAULT_SPOOL_DIRECTORY, help="metrics spool directory")
    parser.add_argument("--disable-metrics", dest="metrics_enabled", action="store_false", help="disable the metrics")
    parser.add_argument("--drain-interval-ms", type=int, default=10)
    parser.add_argument("--out", type=Path, help="write the topology here instead of stdout")
    args = parser.parse_args(argv)

    if args.stable_workers < 1:
        parser.error("--stable-workers must be at least 1")
    if args.temporary_workers < 0:
        parser.error("--temporary-workers must not be negative")
    if args.link_bandwidth_mbps <= 0 or args.temporary_bandwidth_mbps <= 0:
        parser.error("bandwidths must be positive")
    if not 0.0 <= args.beta <= 1.0:
        parser.error("--beta must be in [0, 1]")
    if args.link_topology == "ring" and args.stable_workers < 2:
        parser.error("a ring needs at least two stable workers")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    nodes = build_nodes(args.stable_workers, args.temporary_workers, args.alpha)
    links = build_links(nodes, args.link_topology, args.link_bandwidth_mbps, args.temporary_bandwidth_mbps)
    topology = render(nodes, links, args)

    if args.out:
        args.out.write_text(topology, encoding="utf-8")
    else:
        sys.stdout.write(topology)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
