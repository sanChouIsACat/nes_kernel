#!/usr/bin/env bash

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Shapes the egress of one container interface with tc/netem (E2).
#
# The topology's `bandwidth` field only feeds the placement algorithm; it does not throttle traffic. To make a link
# physically slow, shape it here, inside the worker's container:
#
#   ./shape_links.sh --container nes-worker-2 --rate 10mbit --delay 50ms
#   ./shape_links.sh --container nes-worker-2 --verify
#   ./shape_links.sh --container nes-worker-2 --clear
#
# Requires NET_ADMIN inside the container (docker-compose `cap_add: [NET_ADMIN]`).

set -euo pipefail

usage() {
    cat <<'EOF'
Usage: shape_links.sh --container NAME [--iface IF] [--rate RATE] [--delay DELAY [--jitter JITTER]] [--loss LOSS]
                      [--verify]
                      --container NAME --clear

  --rate     egress rate limit, e.g. 10mbit, 100mbit
  --delay    one-way delay, e.g. 50ms
  --jitter   delay variation, e.g. 5ms
  --loss     packet loss, e.g. 0.1%
  --verify   print the current qdisc counters
  --clear    remove the shaping
EOF
}

container=""
iface="eth0"
rate=""
delay=""
jitter=""
loss=""
verify=0
clear=0

while [[ $# -gt 0 ]]; do
    case "$1" in
        --container) container="${2:?--container needs a value}"; shift 2 ;;
        --iface) iface="${2:?--iface needs a value}"; shift 2 ;;
        --rate) rate="${2:?--rate needs a value}"; shift 2 ;;
        --delay) delay="${2:?--delay needs a value}"; shift 2 ;;
        --jitter) jitter="${2:?--jitter needs a value}"; shift 2 ;;
        --loss) loss="${2:?--loss needs a value}"; shift 2 ;;
        --verify) verify=1; shift ;;
        --clear) clear=1; shift ;;
        -h|--help) usage; exit 0 ;;
        *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
    esac
done

if [[ -z $container ]]; then
    usage >&2
    exit 2
fi

run_tc() {
    docker exec "$container" tc "$@"
}

if [[ $clear -eq 1 ]]; then
    run_tc qdisc del dev "$iface" root 2>/dev/null || true
    echo "cleared $iface in $container"
    exit 0
fi

if [[ $verify -eq 1 ]]; then
    run_tc -s qdisc show dev "$iface"
    exit 0
fi

if [[ -z $rate && -z $delay && -z $loss ]]; then
    echo "nothing to shape: pass --rate, --delay or --loss (or --clear / --verify)" >&2
    exit 2
fi

run_tc qdisc del dev "$iface" root 2>/dev/null || true

if [[ -n $rate ]]; then
    # A token bucket for the rate, netem on top of it for delay and loss.
    run_tc qdisc add dev "$iface" root handle 1: tbf rate "$rate" burst 32kbit latency 400ms
    if [[ -n $delay || -n $loss ]]; then
        netem_args=()
        [[ -n $delay ]] && netem_args+=(delay "$delay")
        [[ -n $jitter ]] && netem_args+=( "$jitter" )
        [[ -n $loss ]] && netem_args+=(loss "$loss")
        run_tc qdisc add dev "$iface" parent 1:1 handle 10: netem "${netem_args[@]}"
    fi
else
    netem_args=()
    [[ -n $delay ]] && netem_args+=(delay "$delay")
    [[ -n $jitter ]] && netem_args+=( "$jitter" )
    [[ -n $loss ]] && netem_args+=(loss "$loss")
    run_tc qdisc add dev "$iface" root netem "${netem_args[@]}"
fi

echo "shaped $iface in $container (rate='${rate:-none}' delay='${delay:-none}' loss='${loss:-none}')"
