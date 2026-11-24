# Experiment scaffolding

Small, dependency-free tools that turn a NES deployment into the runs described in
[`docs/exists_exps/experiment-plan-zh.md`](../../docs/exists_exps/experiment-plan-zh.md). They never modify NES; they
only generate inputs and read the metrics spool that the engine's sidecar writes.

| Tool | Purpose | Experiment |
|---|---|---|
| `generate_topology.py` | writes a topology YAML with STABLE/TEMPORARY workers, per-link bandwidth and the `experiment_metrics` sections | E1, E2, C1, C2 |
| `shape_links.sh` | shapes a worker container's egress with `tc`/`netem`, so that a modelled slow link is also physically slow | E2 |
| `net_bytes_sidecar.py` | samples `ss -tin` next to the engine and writes per-peer `net` records | E5 |
| `summarize_spool.py` | aggregates `<spool>/<node>/*.jsonl` into task, pipeline, placement, payment and loss summaries | all |

## Running a run

```bash
# 1. topology: 5 stable + 2 temporary workers, metrics enabled
./scripts/experiments/generate_topology.py --stable-workers 5 --temporary-workers 2 \
    --spool-directory /var/log/nes-experiments --out topology.yaml

# 2. start the workers with the same spool directory (per worker: node_id and node_ordinal)
nes-single-node-worker -- --grpc="[::]:8080" \
    --worker.experiment_metrics.enabled=true \
    --worker.experiment_metrics.spool_directory=/var/log/nes-experiments \
    --worker.experiment_metrics.node_id=worker-1 \
    --worker.experiment_metrics.node_ordinal=1

# 3. optionally shape one link (inside the worker's container, needs NET_ADMIN)
./scripts/experiments/shape_links.sh --container nes-worker-3 --rate 10mbit --delay 50ms
./scripts/experiments/shape_links.sh --container nes-worker-3 --verify

# 4. run the query through the CLI; its topology carries the coordinator metrics section
nes-cli query --topology topology.yaml "SELECT ..."

# 5. collect network bytes next to every worker (E5)
./scripts/experiments/net_bytes_sidecar.py --node worker-1 --spool /var/log/nes-experiments --interval 1

# 6. summarize
./scripts/experiments/summarize_spool.py --spool /var/log/nes-experiments --format json
```

Throughput itself is measured at the source (input tuples / wall time), so it needs no engine-side metric. The
in-flight time (`onlineNs`) and per-pipeline execution time (`execNs`) come from the `task` records.

## Spool layout

`<spool>/<node>/` contains six fixed, append-only files, which is what LogTail follows:

| File | Written by | Content |
|---|---|---|
| `node.jsonl` | engine, once at startup | `nodeId`, `host`, `temporary`, `computeCapacity`, `memoryCapacity`, `alpha` |
| `task.jsonl` | engine, per finished task | `queryId`, `nodeId`, `pipelineId`, `taskId`, `enqueueNs`, `startNs`, `endNs`, `onlineNs`, `execNs`, `tuples` |
| `pipeline.jsonl` | engine, once per pipeline start | `pipelineId`, `operatorIds`, `isSink` |
| `placement.jsonl` | coordinator, per placement phase | `phase`, `durationNs`, `opCount`, `nodeCount`, `tempNodeCount`, `gridSize`, `reruns` |
| `payment.jsonl` | coordinator, per temporary worker and per claimed operator | `worker`, `operatorId`, `money`, `unitReward`, `allocatedCompute`, `nodeTotal`, `alphaReported`, `paymentMs` |
| `loss.jsonl` | engine sidecar, when it had to drop records | `dropped`, `overwritten` |
| `net.jsonl` | `net_bytes_sidecar.py` | `src`, `dst`, `bytes`, `iface`, `cross_node` |

`queryId` is the stream query's distributed id, so worker and coordinator records join on the same key. Every
record also carries `ts` (wall clock, added by the sidecar).

## Tests

```bash
python3 -m unittest discover -s scripts/experiments/tests -v
```

The tests cover the pure parts: topology rendering and validation, percentile aggregation over synthetic spools,
`ss` parsing, peer mapping, delta accounting and spool writing.

## Known gaps

- `net_bytes_sidecar.py` reads `ss -tin`, i.e. per-socket byte counters, not per-interface eBPF counters. It is enough
  for E5's "bytes per peer" but it cannot see packets that never establish a TCP connection.
- There is no plotting script yet: the summary JSON is meant to be fed to the analysis notebook.
