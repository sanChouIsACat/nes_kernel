/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

#pragma once

#include <cstdint>
#include <limits>

#include <Identifiers/NESStrongType.hpp>

namespace NES::Metrics
{

/// Strong types for the metric records, so that a node id is never confused with a task id or a tuple count.

/// Ordinal of a worker in the spool. The deployment assigns it; the coordinator is 0.
using MetricNodeId = NESStrongType<uint32_t, struct MetricNodeId_, std::numeric_limits<uint32_t>::max(), 0>;

/// Worker-local identifier of one executed task.
using MetricTaskId = NESStrongType<uint64_t, struct MetricTaskId_, std::numeric_limits<uint64_t>::max(), 0>;

/// Number of tuples in the buffer a task executed.
using MetricTupleCount = NESStrongType<uint32_t, struct MetricTupleCount_, std::numeric_limits<uint32_t>::max(), 0>;

/// Monotonic (`steady_clock`) clock reading in nanoseconds.
using MetricTimestampNs = NESStrongType<uint64_t, struct MetricTimestampNs_, std::numeric_limits<uint64_t>::max(), 0>;

/// Wall-clock timestamp in milliseconds since the epoch, attached to every record by the sidecar.
using MetricWallClockMs = NESStrongType<uint64_t, struct MetricWallClockMs_, std::numeric_limits<uint64_t>::max(), 0>;

/// A duration in nanoseconds: phase cost, payment cost, in-flight time.
using MetricDurationNs = NESStrongType<uint64_t, struct MetricDurationNs_, std::numeric_limits<uint64_t>::max(), 0>;

/// Number of operators in an instance or in a pipeline.
using MetricOperatorCount = NESStrongType<uint32_t, struct MetricOperatorCount_, std::numeric_limits<uint32_t>::max(), 0>;

/// Number of workers in the instance: all workers, or the temporary ones.
using MetricWorkerCount = NESStrongType<uint32_t, struct MetricWorkerCount_, std::numeric_limits<uint32_t>::max(), 0>;

/// Number of bids in the critical-value grid, and how many of them the payment integral re-evaluated.
using MetricBidCount = NESStrongType<uint32_t, struct MetricBidCount_, std::numeric_limits<uint32_t>::max(), 0>;

/// Number of records a ring buffer dropped or overwrote.
using MetricRecordCount = NESStrongType<uint64_t, struct MetricRecordCount_, std::numeric_limits<uint64_t>::max(), 0>;

}
