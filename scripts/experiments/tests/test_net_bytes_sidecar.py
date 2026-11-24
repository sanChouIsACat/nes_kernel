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
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import net_bytes_sidecar

SS_FIXTURE = """ESTAB 0 0 10.0.0.1:40000 10.0.0.2:8080
\t cubic wscale:7,7 rto:204 bytes_sent:1234 bytes_received:99
ESTAB 0 0 10.0.0.1:40001 10.0.0.3:8080 bytes_sent:500
"""

# 10.0.0.2 and 10.0.0.3 as the kernel's `__be32` destination address, read as a host-order integer.
FAKE_BPFTRACE = """#!/usr/bin/env bash
cat <<'EOF'
@bytes[33554442]: 1234
@bytes[50331658]: 500
--nes-flush--
EOF
"""


class NetBytesSidecarTest(unittest.TestCase):
    def test_splits_ipv4_and_ipv6_endpoints(self) -> None:
        self.assertEqual(net_bytes_sidecar.split_endpoint("10.0.0.2:8080"), ("10.0.0.2", "8080"))
        self.assertEqual(net_bytes_sidecar.split_endpoint("[::1]:8080"), ("::1", "8080"))

    def test_converts_the_kernel_destination_address(self) -> None:
        self.assertEqual(net_bytes_sidecar.ipv4_from_kernel_u32(33554442), "10.0.0.2")
        self.assertEqual(net_bytes_sidecar.ipv4_from_kernel_u32(0x0100007F), "127.0.0.1")

    def test_parses_bpftrace_map_entries(self) -> None:
        self.assertEqual(net_bytes_sidecar.parse_bpftrace_entry("@bytes[33554442]: 1234"), ("10.0.0.2", 1234))
        self.assertIsNone(net_bytes_sidecar.parse_bpftrace_entry("--nes-flush--"))
        self.assertIsNone(net_bytes_sidecar.parse_bpftrace_entry("Attaching 3 probes..."))
        # IPv6 sockets read as 0.0.0.0 in the IPv4 destination field and are not attributed.
        self.assertIsNone(net_bytes_sidecar.parse_bpftrace_entry("@bytes[0]: 7"))

    def test_groups_bpftrace_entries_into_samples(self) -> None:
        lines = ["@bytes[33554442]: 10\n", "@bytes[50331658]: 20\n", "--nes-flush--\n", "--nes-flush--\n"]

        samples = list(net_bytes_sidecar.read_bpftrace_samples(lines))

        self.assertEqual(samples, [[("10.0.0.2", 10), ("10.0.0.3", 20)], []])

    def test_turns_an_ebpf_sample_into_net_records(self) -> None:
        records = net_bytes_sidecar.sample_records(
            [("10.0.0.2", 1234), ("10.0.0.3", 0)], "worker-1", {"10.0.0.2": "worker-2"}, 42
        )

        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["dst"], "worker-2")
        self.assertEqual(records[0]["bytes"], 1234)
        self.assertEqual(records[0]["ts"], 42)
        self.assertTrue(records[0]["cross_node"])

    def test_auto_prefers_ebpf_and_falls_back_to_ss(self) -> None:
        self.assertEqual(net_bytes_sidecar.select_backend("auto", "bpftrace", available=True), "ebpf")
        self.assertEqual(net_bytes_sidecar.select_backend("auto", "bpftrace", available=False), "ss")
        self.assertEqual(net_bytes_sidecar.select_backend("ss", "bpftrace", available=True), "ss")
        self.assertEqual(net_bytes_sidecar.select_backend("ebpf", None, available=False), "ebpf")

    def test_parses_counters_from_the_ss_info_block_and_from_the_socket_line(self) -> None:
        sockets = net_bytes_sidecar.parse_ss(SS_FIXTURE)

        self.assertEqual(len(sockets), 2)
        self.assertEqual(sockets[0]["peer"], "10.0.0.2:8080")
        self.assertEqual(sockets[0]["bytes_sent"], 1234)
        self.assertEqual(sockets[1]["peer"], "10.0.0.3:8080")
        self.assertEqual(sockets[1]["bytes_sent"], 500)

    def test_maps_ss_peers_to_worker_names(self) -> None:
        records = net_bytes_sidecar.records_for(
            net_bytes_sidecar.parse_ss(SS_FIXTURE), "worker-1", {"10.0.0.2": "worker-2", "10.0.0.3": "worker-3"}
        )

        self.assertEqual([record["dst"] for record in records], ["worker-2", "worker-3"])
        self.assertTrue(all(record["cross_node"] for record in records))

    def test_turns_cumulative_ss_counters_into_interval_deltas(self) -> None:
        previous: dict[tuple[str, str], int] = {}
        first = net_bytes_sidecar.records_for(net_bytes_sidecar.parse_ss(SS_FIXTURE), "worker-1", {})
        emitted = net_bytes_sidecar.deltas(previous, first, 1_000)

        self.assertEqual([record["bytes"] for record in emitted], [1234, 500])

        second = [
            {"src": "worker-1", "dst": "10.0.0.2", "bytes": 2000, "pkts": 0, "iface": "tcp", "cross_node": True},
            {"src": "worker-1", "dst": "10.0.0.3", "bytes": 500, "pkts": 0, "iface": "tcp", "cross_node": True},
        ]
        emitted = net_bytes_sidecar.deltas(previous, second, 2_000)

        self.assertEqual(len(emitted), 1)
        self.assertEqual(emitted[0]["bytes"], 766)

    def test_ss_backend_writes_net_records(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            spool = Path(directory)
            fixture = spool / "ss.txt"
            fixture.write_text(SS_FIXTURE, encoding="utf-8")

            exit_code = net_bytes_sidecar.main(
                ["--node", "worker-1", "--spool", str(spool), "--backend", "ss", "--ss-file", str(fixture), "--once"]
            )

            self.assertEqual(exit_code, 0)
            lines = (spool / "worker-1" / "net.jsonl").read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(json.loads(lines[0])["bytes"], 1234)

    def test_ebpf_backend_writes_net_records_from_bpftrace_output(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            spool = Path(directory)
            bpftrace = spool / "fake-bpftrace"
            bpftrace.write_text(FAKE_BPFTRACE, encoding="utf-8")
            bpftrace.chmod(0o755)
            host_map = spool / "hosts.json"
            host_map.write_text(json.dumps({"10.0.0.2": "worker-2"}), encoding="utf-8")

            exit_code = net_bytes_sidecar.main(
                [
                    "--node",
                    "worker-1",
                    "--spool",
                    str(spool),
                    "--backend",
                    "ebpf",
                    "--bpftrace",
                    str(bpftrace),
                    "--host-map",
                    str(host_map),
                    "--once",
                ]
            )

            self.assertEqual(exit_code, 0)
            records = [json.loads(line) for line in (spool / "worker-1" / "net.jsonl").read_text(encoding="utf-8").splitlines()]
            self.assertEqual(len(records), 2)
            self.assertEqual(records[0]["dst"], "worker-2")
            self.assertEqual(records[0]["bytes"], 1234)
            self.assertEqual(records[1]["dst"], "10.0.0.3")

    def test_ebpf_backend_reports_a_missing_binary(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(SystemExit):
                net_bytes_sidecar.main(
                    ["--node", "worker-1", "--backend", "ebpf", "--bpftrace", str(Path(directory) / "missing"), "--once"]
                )


if __name__ == "__main__":
    unittest.main()
