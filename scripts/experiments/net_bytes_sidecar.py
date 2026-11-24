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

"""Collects per-peer TCP byte counters on the operating system level and writes them as `net` records (E5).

This runs next to NES, not inside it: the engine has no network counters, and E5 must not depend on the engine's
metrics. Two backends exist:

  - `ebpf` (default): a bpftrace program on `tcp_sendmsg`/`kretprobe:tcp_sendmsg` sums the sent bytes per destination
    IPv4 address. It sees every established TCP connection and needs `bpftrace` plus the usual BPF privileges
    (root, or CAP_BPF + CAP_PERFMON).
  - `ss` (fallback): samples `ss -tin`, i.e. per-socket counters. It works without privileges but only sees sockets
    that are still open at sample time.

Both write the same JSONL shape as the engine's spool, so LogTail ships everything from the same directory.

Examples:
    net_bytes_sidecar.py --node worker-1 --spool /var/log/nes-experiments --interval 1
    net_bytes_sidecar.py --node worker-1 --backend ss --spool /var/log/nes-experiments
    net_bytes_sidecar.py --ss-file fixture.txt --node worker-1 --host-map hosts.json --once
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import socket
import struct
import subprocess
import sys
import time
from collections.abc import Iterable, Iterator
from pathlib import Path

BYTES_SENT = re.compile(r"bytes_sent:(\d+)")
BPFTRACE_ENTRY = re.compile(r"@bytes\[(\d+)\]:\s*(\d+)")
DELIMITER = re.compile(r"\s+")
FLUSH_SENTINEL = "--nes-flush--"

BPFTRACE_SCRIPT = r"""
kprobe:tcp_sendmsg
{
    @sk[tid] = arg0;
}

kretprobe:tcp_sendmsg
/@sk[tid]/
{
    $sent = retval;
    if ($sent > 0)
    {
        $sk = (struct sock *)@sk[tid];
        @bytes[$sk->__sk_common.skc_daddr] = sum($sent);
    }
    delete(@sk[tid]);
}

interval:s:1
{
    print(@bytes);
    printf("--nes-flush--\n");
    clear(@bytes);
}
"""


def split_endpoint(endpoint: str) -> tuple[str, str]:
    """Splits `ip:port` or `[v6]:port` into (host, port)."""
    if endpoint.startswith("["):
        host, _, port = endpoint[1:].partition("]:")
        return host, port
    host, _, port = endpoint.rpartition(":")
    return host, port


def ipv4_from_kernel_u32(value: int) -> str:
    """Converts the `__be32` destination address that bpftrace reads from `skc_daddr` into a dotted address.

    The field is stored in network byte order; reading it as a host-order integer byte-swaps it on little-endian
    machines, so packing it little-endian restores the address.
    """
    return socket.inet_ntoa(struct.pack("<I", value & 0xFFFFFFFF))


def parse_bpftrace_entry(line: str) -> tuple[str, int] | None:
    """Parses one `@bytes[<addr>]: <bytes>` line of the bpftrace map dump."""
    match = BPFTRACE_ENTRY.search(line)
    if not match:
        return None
    address = ipv4_from_kernel_u32(int(match.group(1)))
    if address == "0.0.0.0":
        # IPv6 sockets keep their destination in `skc_v6_daddr`, so `skc_daddr` reads as zero for them.
        return None
    return address, int(match.group(2))


def read_bpftrace_samples(stream: Iterable[str]) -> Iterator[list[tuple[str, int]]]:
    """Yields one sample per bpftrace interval block.

    The bpftrace program prints the map and then a sentinel, so a block is complete even when the map was empty and
    nothing was printed for it.
    """
    entries: list[tuple[str, int]] = []
    for line in stream:
        if line.strip() == FLUSH_SENTINEL:
            yield entries
            entries = []
            continue
        parsed = parse_bpftrace_entry(line)
        if parsed is not None:
            entries.append(parsed)

    if entries:
        yield entries


def parse_ss(output: str) -> list[dict]:
    """Parses `ss -tin` output into one entry per established TCP socket.

    The counters of a socket live in the TCP-info block that follows (or shares) the `ESTAB ... local peer` line, so
    every line that carries `bytes_sent:` is attributed to the most recent socket.
    """
    sockets: list[dict] = []
    current: dict | None = None

    for line in output.splitlines():
        stripped = line.strip()
        if not stripped:
            continue

        tokens = DELIMITER.split(stripped)
        is_socket_line = stripped.startswith("ESTAB") or (not line[0].isspace() and len(tokens) >= 5)
        if is_socket_line and len(tokens) >= 5:
            current = {"local": tokens[3], "peer": tokens[4], "bytes_sent": 0}
            sockets.append(current)

        if current is not None:
            match = BYTES_SENT.search(stripped)
            if match:
                current["bytes_sent"] = max(current["bytes_sent"], int(match.group(1)))

    return sockets


def records_for(sockets: list[dict], node_host: str, host_map: dict[str, str]) -> list[dict]:
    """Maps every socket to one `net` record: who we are, who the peer is, and how many bytes we sent."""
    records: list[dict] = []
    for socket in sockets:
        peer_ip, _ = split_endpoint(socket["peer"])
        peer_host = host_map.get(peer_ip, peer_ip)
        records.append(
            {
                "type": "net",
                "src": node_host,
                "dst": peer_host,
                "bytes": socket["bytes_sent"],
                "pkts": 0,
                "iface": "tcp",
                "cross_node": peer_host != node_host,
            }
        )
    return records


def deltas(previous: dict[tuple[str, str], int], records: list[dict], timestamp_ms: int) -> list[dict]:
    """Turns cumulative per-peer counters into per-interval byte counts, skipping peers that sent nothing."""
    emitted: list[dict] = []
    for record in records:
        key = (record["src"], record["dst"])
        delta = record["bytes"] - previous.get(key, 0)
        if delta > 0:
            emitted.append({**record, "bytes": delta, "ts": timestamp_ms})
        previous[key] = record["bytes"]
    return emitted


def sample_records(sample: list[tuple[str, int]], node_host: str, host_map: dict[str, str], timestamp_ms: int) -> list[dict]:
    """Turns one eBPF sample (destination address, bytes) into `net` records. The program already cleared per sample."""
    return [
        {
            "type": "net",
            "src": node_host,
            "dst": host_map.get(address, address),
            "bytes": sent,
            "pkts": 0,
            "iface": "tcp",
            "cross_node": host_map.get(address, address) != node_host,
            "ts": timestamp_ms,
        }
        for address, sent in sample
        if sent > 0
    ]


def select_backend(requested: str, bpftrace: str | None, available: bool | None = None) -> str:
    """`auto` prefers eBPF and falls back to `ss`; the explicit backends are returned unchanged.

    `available` is injectable so the decision can be tested without the host's privileges.
    """
    if requested != "auto":
        return requested
    has_bpftrace = available if available is not None else (bpftrace is not None and shutil.which(bpftrace) is not None)
    return "ebpf" if has_bpftrace else "ss"


def ebpf_available(bpftrace: str) -> bool:
    return shutil.which(bpftrace) is not None


def run_ebpf(args: argparse.Namespace, host_map: dict[str, str], output) -> int:
    if not ebpf_available(args.bpftrace):
        raise SystemExit(
            f"bpftrace not found ({args.bpftrace}); install it or pass --backend ss / --bpftrace <path>"
        )

    process = subprocess.Popen(
        [args.bpftrace, "-q", "-e", BPFTRACE_SCRIPT],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        for sample in read_bpftrace_samples(process.stdout):
            for record in sample_records(sample, args.node, host_map, int(time.time() * 1000)):
                emit(record, output)
            if args.once:
                break
    except KeyboardInterrupt:
        return 0
    finally:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
    return 0


def run_ss(args: argparse.Namespace, host_map: dict[str, str], output) -> int:
    previous: dict[tuple[str, str], int] = {}
    try:
        while True:
            text = args.ss_file.read_text(encoding="utf-8") if args.ss_file else read_ss()
            records = deltas(previous, records_for(parse_ss(text), args.node, host_map), int(time.time() * 1000))
            for record in records:
                emit(record, output)
            if args.once or args.ss_file:
                break
            time.sleep(args.interval)
    except KeyboardInterrupt:
        return 0
    return 0


def emit(record: dict, output) -> None:
    line = json.dumps(record, sort_keys=True)
    if output:
        output.write(line + "\n")
        output.flush()
    else:
        print(line)


def read_ss() -> str:
    return subprocess.run(["ss", "-tinH", "state", "established"], check=True, capture_output=True, text=True).stdout


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--node", required=True, help="this worker's name, written as the record's src")
    parser.add_argument("--spool", type=Path, help="append net.jsonl under <spool>/<node>/")
    parser.add_argument("--backend", choices=("auto", "ebpf", "ss"), default="auto", help="collection backend")
    parser.add_argument("--bpftrace", default="bpftrace", help="bpftrace binary, or a stand-in for tests")
    parser.add_argument("--host-map", type=Path, help="JSON map from peer IP to worker name")
    parser.add_argument("--interval", type=float, default=1.0, help="sampling interval in seconds (ss backend)")
    parser.add_argument("--ss-file", type=Path, help="parse this ss output instead of running ss (for tests)")
    parser.add_argument("--once", action="store_true", help="emit one sample and exit")
    args = parser.parse_args(argv)

    host_map: dict[str, str] = json.loads(args.host_map.read_text(encoding="utf-8")) if args.host_map else {}
    output = None
    if args.spool:
        output_directory = args.spool / args.node
        output_directory.mkdir(parents=True, exist_ok=True)
        output = (output_directory / "net.jsonl").open("a", encoding="utf-8")

    try:
        backend = select_backend(args.backend, args.bpftrace)
        if backend == "ebpf":
            return run_ebpf(args, host_map, output)
        return run_ss(args, host_map, output)
    finally:
        if output:
            output.close()


if __name__ == "__main__":
    raise SystemExit(main())
