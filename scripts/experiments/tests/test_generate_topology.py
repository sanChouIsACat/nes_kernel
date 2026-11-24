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

import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import generate_topology


def render(argv: list[str]) -> str:
    args = generate_topology.parse_args(argv)
    nodes = generate_topology.build_nodes(args.stable_workers, args.temporary_workers, args.alpha)
    links = generate_topology.build_links(nodes, args.link_topology, args.link_bandwidth_mbps, args.temporary_bandwidth_mbps)
    return generate_topology.render(nodes, links, args)


class GenerateTopologyTest(unittest.TestCase):
    def test_emits_one_worker_per_requested_node(self) -> None:
        topology = render(["--stable-workers", "3", "--temporary-workers", "2"])

        workers = [line for line in topology.splitlines() if line.startswith('  - host: "')]
        self.assertEqual(len(workers), 5)
        self.assertEqual(topology.count("node_kind: STABLE"), 3)
        self.assertEqual(topology.count("node_kind: TEMPORARY"), 2)
        self.assertIn("placement_strategy: MGPA", topology)
        self.assertIn("experiment_metrics:", topology)
        self.assertIn("enabled: true", topology)

    def test_ordinals_are_unique_and_temporary_workers_come_last(self) -> None:
        topology = render(["--stable-workers", "2", "--temporary-workers", "2"])

        ordinals = [line.split(":")[1].strip() for line in topology.splitlines() if "node_ordinal" in line]
        self.assertEqual(ordinals, ["0"])

        worker_ordinals = [node.ordinal for node in generate_topology.build_nodes(2, 2, 0.2)]
        self.assertEqual(worker_ordinals, [1, 2, 3, 4])

    def test_every_downstream_edge_carries_a_bandwidth(self) -> None:
        topology = render(["--stable-workers", "3", "--temporary-workers", "1"])
        downstream_lines = [line for line in topology.splitlines() if line.startswith('      - host: "')]

        self.assertGreater(len(downstream_lines), 0)
        bandwidth_lines = [line for line in topology.splitlines() if "bandwidth:" in line]
        self.assertEqual(len(bandwidth_lines), len(downstream_lines))

    def test_full_mesh_links_every_stable_pair_once(self) -> None:
        nodes = generate_topology.build_nodes(3, 0, 0.2)
        links = generate_topology.build_links(nodes, "full-mesh", 1000.0, 100.0)

        self.assertEqual(sorted(peer for peer, _ in links["worker-1"]), ["worker-2", "worker-3"])
        self.assertEqual(sorted(peer for peer, _ in links["worker-2"]), ["worker-1", "worker-3"])

    def test_ring_links_only_the_successor(self) -> None:
        nodes = generate_topology.build_nodes(4, 0, 0.2)
        links = generate_topology.build_links(nodes, "ring", 1000.0, 100.0)

        self.assertEqual(links["worker-1"], [("worker-2", 1000.0)])
        self.assertEqual(links["worker-4"], [("worker-1", 1000.0)])

    def test_temporary_workers_reach_every_stable_worker(self) -> None:
        nodes = generate_topology.build_nodes(2, 1, 0.2)
        links = generate_topology.build_links(nodes, "full-mesh", 1000.0, 100.0)

        self.assertEqual(sorted(peer for peer, _ in links["temp-1"]), ["worker-1", "worker-2"])
        self.assertTrue(all(bandwidth == 100.0 for _, bandwidth in links["temp-1"]))
        self.assertIn(("temp-1", 100.0), links["worker-1"])

    def test_rejects_invalid_requests(self) -> None:
        with self.assertRaises(SystemExit):
            generate_topology.parse_args(["--stable-workers", "0"])
        with self.assertRaises(SystemExit):
            generate_topology.parse_args(["--temporary-workers", "-1"])
        with self.assertRaises(SystemExit):
            generate_topology.parse_args(["--beta", "1.5"])
        with self.assertRaises(SystemExit):
            generate_topology.parse_args(["--link-topology", "ring", "--stable-workers", "1"])

    def test_main_writes_the_requested_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "topology.yaml"
            exit_code = generate_topology.main(["--stable-workers", "2", "--out", str(target)])

            self.assertEqual(exit_code, 0)
            self.assertTrue(target.exists())
            self.assertIn("workers:", target.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
