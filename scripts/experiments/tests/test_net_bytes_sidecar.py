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

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import net_bytes_sidecar

FIXTURE = """ESTAB 0 0 10.0.0.1:40000 10.0.0.2:8080
\t cubic wscale:7,7 rto:204 bytes_sent:1234 bytes_received:99
ESTAB 0 0 10.0.0.1:40001 10.0.0.3:8080 bytes_sent:500
"""


class NetBytesSidecarTest(unittest.TestCase):
    def test_splits_ipv4_and_ipv6_endpoints(self) -> None:
        self.assertEqual(net_bytes_sidecar.split_endpoint("10.0.0.2:8080"), ("10.0.0.2", "8080"))
        self.assertEqual(net_bytes_sidecar.split_endpoint("[::1]:8080"), ("::1", "8080"))

    def test_parses_counters_from_the_info_block_and_from_the_socket_line(self) -> None:
        sockets = net_bytes_sidecar.parse_ss(FIXTURE)

        self.assertEqual(len(sockets), 2)
        self.assertEqual(sockets[0]["peer"], "10.0.0.2:8080")
        self.assertEqual(sockets[0]["bytes_sent"], 1234)
        self.assertEqual(sockets[1]["peer"], "10.0.0.3:8080")
        self.assertEqual(sockets[1]["bytes_sent"], 500)

    def test_maps_peers_to_worker_names(self) -> None:
        records = net_bytes_sidecar.records_for(
            net_bytes_sidecar.parse_ss(FIXTURE), "worker-1", {"10.0.0.2": "worker-2", "10.0.0.3": "worker-3"}
        )

        self.assertEqual([record["dst"] for record in records], ["worker-2", "worker-3"])
        self.assertTrue(all(record["cross_node"] for record in records))
        self.assertEqual(records[0]["src"], "worker-1")

    def test_unknown_peers_keep_their_address(self) -> None:
        records = net_bytes_sidecar.records_for(net_bytes_sidecar.parse_ss(FIXTURE), "worker-1", {})

        self.assertEqual(records[0]["dst"], "10.0.0.2")

    def test_turns_cumulative_counters_into_interval_deltas(self) -> None:
        previous: dict[tuple[str, str], int] = {}
        first = net_bytes_sidecar.records_for(net_bytes_sidecar.parse_ss(FIXTURE), "worker-1", {})
        emitted = net_bytes_sidecar.deltas(previous, first, 1_000)

        self.assertEqual([record["bytes"] for record in emitted], [1234, 500])
        self.assertEqual(emitted[0]["ts"], 1_000)

        second = [
            {"src": "worker-1", "dst": "10.0.0.2", "bytes": 2000, "pkts": 0, "iface": "tcp", "cross_node": True},
            {"src": "worker-1", "dst": "10.0.0.3", "bytes": 500, "pkts": 0, "iface": "tcp", "cross_node": True},
        ]
        emitted = net_bytes_sidecar.deltas(previous, second, 2_000)

        self.assertEqual(len(emitted), 1)
        self.assertEqual(emitted[0]["bytes"], 766)

    def test_writes_net_records_to_the_spool(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            spool = Path(directory)
            fixture = spool / "ss.txt"
            fixture.write_text(FIXTURE, encoding="utf-8")

            exit_code = net_bytes_sidecar.main(
                ["--node", "worker-1", "--spool", str(spool), "--ss-file", str(fixture), "--once"]
            )

            self.assertEqual(exit_code, 0)
            lines = (spool / "worker-1" / "net.jsonl").read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 2)
            record = json.loads(lines[0])
            self.assertEqual(record["type"], "net")
            self.assertEqual(record["src"], "worker-1")
            self.assertEqual(record["bytes"], 1234)


if __name__ == "__main__":
    unittest.main()
