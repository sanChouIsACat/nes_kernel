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

import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import summarize_spool

INVALID_OPERATOR_ID = (1 << 64) - 1


def task_record(online_ns: int, exec_ns: int, tuples: int) -> dict:
    return {
        "type": "task",
        "queryId": "q-1",
        "nodeId": 1,
        "pipelineId": 7,
        "taskId": 0,
        "enqueueNs": 0,
        "startNs": 0,
        "endNs": online_ns,
        "onlineNs": online_ns,
        "execNs": exec_ns,
        "tuples": tuples,
    }


class SummarizeSpoolTest(unittest.TestCase):
    def setUp(self) -> None:
        self._directory = tempfile.TemporaryDirectory()
        self.spool = Path(self._directory.name)
        self.node = self.spool / "worker-1"
        self.node.mkdir()

    def tearDown(self) -> None:
        self._directory.cleanup()

    def write(self, name: str, records: list[dict]) -> None:
        (self.node / name).write_text("".join(json.dumps(record) + "\n" for record in records), encoding="utf-8")

    def test_task_counts_tuples_and_percentiles(self) -> None:
        self.write(
            "task.jsonl",
            [
                task_record(1_000_000, 500_000, 10),
                task_record(2_000_000, 500_000, 10),
                task_record(3_000_000, 500_000, 10),
                task_record(4_000_000, 500_000, 10),
            ],
        )

        summary = summarize_spool.summarize(self.spool)
        entry = summary["tasks"]["q-1|1"]

        self.assertEqual(entry["tasks"], 4)
        self.assertEqual(entry["tuples"], 40)
        self.assertAlmostEqual(entry["online_ms_p50"], 2.0)
        self.assertAlmostEqual(entry["online_ms_p99"], 4.0)
        self.assertAlmostEqual(entry["exec_total_ms"], 2.0)

    def test_pipelines_join_the_operator_ids(self) -> None:
        self.write("task.jsonl", [task_record(1_000_000, 1_000_000, 1)])
        self.write(
            "pipeline.jsonl",
            [{"type": "pipeline", "queryId": "q-1", "nodeId": 1, "pipelineId": 7, "operatorIds": [11, 22], "isSink": True}],
        )

        summary = summarize_spool.summarize(self.spool)
        entry = summary["pipelines"]["q-1|1|7"]

        self.assertEqual(entry["operator_ids"], [11, 22])
        self.assertAlmostEqual(entry["exec_total_ms"], 1.0)

    def test_placement_phases_are_aggregated(self) -> None:
        self.write(
            "placement.jsonl",
            [
                {"type": "placement", "queryId": "q-1", "phase": "baseline", "durationNs": 1_000_000},
                {"type": "placement", "queryId": "q-1", "phase": "baseline", "durationNs": 3_000_000},
                {"type": "placement", "queryId": "q-1", "phase": "payment", "durationNs": 5_000_000},
            ],
        )

        summary = summarize_spool.summarize(self.spool)

        self.assertEqual(summary["placement"]["q-1|baseline"]["count"], 2)
        # Nearest-rank P50 of [1 ms, 3 ms] is the lower of the two, i.e. 1 ms.
        self.assertAlmostEqual(summary["placement"]["q-1|baseline"]["median_ms"], 1.0)
        self.assertAlmostEqual(summary["placement"]["q-1|payment"]["total_ms"], 5.0)

    def test_payments_split_into_node_totals_and_operator_money(self) -> None:
        self.write(
            "payment.jsonl",
            [
                {
                    "type": "payment",
                    "queryId": "q-1",
                    "worker": "temp-1:8080",
                    "operatorId": INVALID_OPERATOR_ID,
                    "nodeTotal": 1.0,
                    "unitReward": 0.5,
                    "allocatedCompute": 2,
                    "alphaReported": 0.1,
                    "paymentMs": 2.0,
                },
                {"type": "payment", "queryId": "q-1", "worker": "temp-1:8080", "operatorId": 11, "money": 0.5},
                {"type": "payment", "queryId": "q-1", "worker": "temp-1:8080", "operatorId": 12, "money": 0.5},
            ],
        )

        summary = summarize_spool.summarize(self.spool)

        self.assertAlmostEqual(summary["payments"]["q-1|temp-1:8080"]["node_total"], 1.0)
        self.assertAlmostEqual(summary["operator_money"]["q-1|11"], 0.5)
        self.assertAlmostEqual(summary["operator_money"]["q-1|12"], 0.5)

    def test_losses_are_reported_per_node(self) -> None:
        self.write("loss.jsonl", [{"type": "loss", "nodeId": 1, "dropped": 3, "overwritten": 0}])

        summary = summarize_spool.summarize(self.spool)

        self.assertEqual(summary["losses"]["1"]["dropped"], 3)

    def test_missing_files_are_not_an_error(self) -> None:
        summary = summarize_spool.summarize(self.spool)

        self.assertEqual(summary["tasks"], {})
        self.assertEqual(summary["payments"], {})
        self.assertEqual(summarize_spool.load_jsonl(self.node / "does-not-exist.jsonl"), [])

    def test_csv_contains_one_row_per_query_and_node(self) -> None:
        self.write("task.jsonl", [task_record(1_000_000, 500_000, 10)])
        summary = summarize_spool.summarize(self.spool)

        stream = io.StringIO()
        summarize_spool.write_csv(summarize_spool.to_rows(summary), stream)

        lines = stream.getvalue().splitlines()
        self.assertEqual(lines[0], "query,node,tasks,tuples,online_ms_p50,online_ms_p99,exec_total_ms")
        self.assertEqual(lines[1], "q-1,1,1,10,1.0,1.0,0.5")


if __name__ == "__main__":
    unittest.main()
