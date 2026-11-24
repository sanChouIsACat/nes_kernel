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
metrics. The script samples `ss -tin` (no privileges needed) and emits the same JSONL shape as the engine's spool,
so LogTail ships both from the same directory.

Examples:
    net_bytes_sidecar.py --node worker-1 --spool /var/log/nes-experiments --interval 1
    net_bytes_sidecar.py --ss-file fixture.txt --node worker-1 --host-map hosts.json --once
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from pathlib import Path

BYTES_SENT = re.compile(r"bytes_sent:(\d+)")
DELIMITER = re.compile(r"\s+")


def split_endpoint(endpoint: str) -> tuple[str, str]:
    """Splits `ip:port` or `[v6]:port` into (host, port)."""
    if endpoint.startswith("["):
        host, _, port = endpoint[1:].partition("]:")
        return host, port
    host, _, port = endpoint.rpartition(":")
    return host, port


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
            head, local, peer = tokens[0], tokens[3], tokens[4]
            if head != "ESTAB" and not peer:
                continue
            current = {"local": local, "peer": peer, "bytes_sent": 0}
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


def read_ss() -> str:
    return subprocess.run(["ss", "-tinH", "state", "established"], check=True, capture_output=True, text=True).stdout


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--node", required=True, help="this worker's name, written as the record's src")
    parser.add_argument("--spool", type=Path, help="append net.jsonl under <spool>/<node>/")
    parser.add_argument("--host-map", type=Path, help="JSON map from peer IP to worker name")
    parser.add_argument("--interval", type=float, default=1.0, help="sampling interval in seconds")
    parser.add_argument("--ss-file", type=Path, help="parse this file instead of running ss (for tests)")
    parser.add_argument("--once", action="store_true", help="emit one sample and exit")
    args = parser.parse_args(argv)

    host_map: dict[str, str] = json.loads(args.host_map.read_text(encoding="utf-8")) if args.host_map else {}
    output = None
    if args.spool:
        output_directory = args.spool / args.node
        output_directory.mkdir(parents=True, exist_ok=True)
        output = (output_directory / "net.jsonl").open("a", encoding="utf-8")

    previous: dict[tuple[str, str], int] = {}
    try:
        while True:
            text = args.ss_file.read_text(encoding="utf-8") if args.ss_file else read_ss()
            records = deltas(previous, records_for(parse_ss(text), args.node, host_map), int(time.time() * 1000))
            for record in records:
                line = json.dumps(record, sort_keys=True)
                if output:
                    output.write(line + "\n")
                    output.flush()
                else:
                    print(line)
            if args.once or args.ss_file:
                break
            time.sleep(args.interval)
    except KeyboardInterrupt:
        return 0
    finally:
        if output:
            output.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
