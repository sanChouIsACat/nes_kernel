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

#include <cstddef>
#include <deque>
#include <mutex>
#include <utility>
#include <variant>
#include <vector>

#include <Metrics/MetricsRecord.hpp>

namespace NES::Metrics
{

/// The flow- and control-plane records: a pipeline starts, a placement phase runs, a worker is paid, a process starts.
using ControlRecord = std::variant<NodeRecord, PipelineRecord, PlacementRecord, PaymentRecord>;

/// A lossless queue for the control- and flow-plane records.
///
/// The data plane (`task` records) is deliberately allowed to drop when the sidecar falls behind; these records are
/// not. A missing `node` record breaks the host/ordinal mapping, a missing `pipeline` record breaks the join with the
/// task records, and a missing payment record makes the accounting wrong. They are emitted once per process, once per
/// pipeline, or at plan time, so an unbounded queue costs little memory and is never on the hot path.
class ControlRecordQueue
{
public:
    void push(ControlRecord record);

    /// Moves every queued record into `out`, preserving order.
    void drainInto(std::vector<ControlRecord>& out);

    [[nodiscard]] size_t size() const;

private:
    mutable std::mutex mutex;
    std::deque<ControlRecord> records;
};

}
