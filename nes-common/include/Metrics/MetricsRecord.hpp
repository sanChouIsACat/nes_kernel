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

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <string_view>
#include <type_traits>
#include <utility>

#include <Identifiers/Identifiers.hpp>
#include <Metrics/MetricsTypes.hpp>
#include <Util/WorkerResources.hpp>

namespace NES::Metrics
{

/// The record kinds the hot path can emit. The numeric values are part of the spool format: append new kinds, never
/// renumber existing ones.
enum class RecordType : uint8_t
{
    NODE = 1,
    TASK = 2,
    PIPELINE = 3,
    PLACEMENT = 4,
    PAYMENT = 5,
    LOSS = 6
};

/// A pipeline record carries at most this many operator ids. Longer pipelines are truncated and flagged.
inline constexpr uint32_t MAX_OPERATORS_PER_PIPELINE = 32;

/// Fixed capacity of the host field in a node record, so that every record stays trivially copyable.
inline constexpr uint32_t HOST_NAME_LENGTH = 64;

/// Fixed capacity of the query id field. NES query ids are strings: a distributed name or a local UUID (36 chars).
inline constexpr uint32_t QUERY_ID_LENGTH = 40;

/// Copies a query id into a record field, truncating instead of overflowing.
inline void assignQueryId(char (&field)[QUERY_ID_LENGTH], const std::string_view queryId)
{
    const auto length = std::min(queryId.size(), static_cast<size_t>(QUERY_ID_LENGTH - 1));
    std::memcpy(field, queryId.data(), length);
    field[length] = '\0';
}

/// One task execution. Written from the query engine's worker thread when a task completes; `enqueueNs` is stamped
/// when the task enters the queue, so the sidecar and the analysis can both derive wait, execution, and in-flight time.
///
/// All `*Ns` fields are `steady_clock` nanoseconds, taken on the worker's thread. The sidecar converts them to wall
/// clock when it drains the buffer.
struct TaskRecord
{
    RecordType type = RecordType::TASK;
    MetricNodeId nodeId{MetricNodeId::INVALID};
    MetricTupleCount tuples{MetricTupleCount::INVALID};
    char queryId[QUERY_ID_LENGTH] = {};
    PipelineId pipelineId{PipelineId::INVALID};
    MetricTaskId taskId{MetricTaskId::INVALID};
    MetricTimestampNs enqueueNs{MetricTimestampNs::INVALID};
    MetricTimestampNs startNs{MetricTimestampNs::INVALID};
    MetricTimestampNs endNs{MetricTimestampNs::INVALID};

    /// Time the task was in flight, i.e., the queue length replacement used by the throughput experiments.
    [[nodiscard]] MetricDurationNs onlineNs() const { return MetricDurationNs{endNs.getRawValue() - enqueueNs.getRawValue()}; }

    /// Time the task actually executed.
    [[nodiscard]] MetricDurationNs execNs() const { return MetricDurationNs{endNs.getRawValue() - startNs.getRawValue()}; }

    /// Time the task waited before a worker picked it up.
    [[nodiscard]] MetricDurationNs waitNs() const { return MetricDurationNs{startNs.getRawValue() - enqueueNs.getRawValue()}; }
};

namespace detail
{
/// Strong types have no default constructor, so the fixed-size operator array is built explicitly.
template <size_t... Indices>
std::array<OperatorId, MAX_OPERATORS_PER_PIPELINE> invalidOperatorIds(std::index_sequence<Indices...>)
{
    return {((void)Indices, OperatorId{OperatorId::INVALID})...};
}
}

/// The operator set of one pipeline. Written once per pipeline when it starts, so that task records only carry the
/// `pipelineId` and the analysis can join both.
struct PipelineRecord
{
    PipelineRecord() : operatorIds(detail::invalidOperatorIds(std::make_index_sequence<MAX_OPERATORS_PER_PIPELINE>{})) { }

    RecordType type = RecordType::PIPELINE;
    bool isSink = false;
    bool truncated = false;
    MetricNodeId nodeId{MetricNodeId::INVALID};
    MetricOperatorCount operatorCount{MetricOperatorCount{0}};
    char queryId[QUERY_ID_LENGTH] = {};
    PipelineId pipelineId{PipelineId::INVALID};
    MetricTimestampNs timeNs{MetricTimestampNs::INVALID};
    std::array<OperatorId, MAX_OPERATORS_PER_PIPELINE> operatorIds;
};

/// One phase of the placement step. Written by the coordinator (optimizer) side.
struct PlacementRecord
{
    enum class Phase : uint8_t
    {
        TOTAL = 0,
        BASELINE = 1,
        ELIGIBILITY = 2,
        KNAPSACK = 3,
        PAYMENT = 4,
        DECOMPOSE = 5
    };

    RecordType type = RecordType::PLACEMENT;
    Phase phase = Phase::TOTAL;
    bool feasible = true;
    MetricOperatorCount opCount{MetricOperatorCount{0}};
    MetricWorkerCount nodeCount{MetricWorkerCount{0}};
    MetricWorkerCount tempNodeCount{MetricWorkerCount{0}};
    MetricBidCount gridSize{MetricBidCount{0}};
    MetricBidCount reruns{MetricBidCount{0}};
    char queryId[QUERY_ID_LENGTH] = {};
    MetricDurationNs durationNs{MetricDurationNs{0}};
    MetricTimestampNs timeNs{MetricTimestampNs::INVALID};
};

/// The money one temporary worker receives for one claimed operator. A record with an invalid operator id summarizes
/// the whole worker.
struct PaymentRecord
{
    RecordType type = RecordType::PAYMENT;
    char queryId[QUERY_ID_LENGTH] = {};
    /// The paid temporary worker. Payments are computed on the coordinator, which has no numeric id for remote
    /// workers, so the host is recorded; the R0 node records map it to the worker's ordinal.
    char worker[HOST_NAME_LENGTH] = {};
    OperatorId operatorId{OperatorId::INVALID};
    ComputeCapacity allocatedCompute{ComputeCapacity{0}};
    MetricTimestampNs timeNs{MetricTimestampNs::INVALID};
    Payment money{Payment{0.0}};
    UnitReward unitReward{UnitReward{0.0}};
    Payment nodeTotal{Payment{0.0}};
    Coefficient alphaReported{Coefficient{0.0}};
    MetricDurationNs paymentNs{MetricDurationNs{0}};
};

/// Static node metadata, written once per process start.
struct NodeRecord
{
    RecordType type = RecordType::NODE;
    MetricNodeId nodeId{MetricNodeId::INVALID};
    bool temporary = false;
    ComputeCapacity computeCapacity{ComputeCapacity{0}};
    MemoryCapacity memoryCapacity{MemoryCapacity{0}};
    MetricTimestampNs timeNs{MetricTimestampNs::INVALID};
    Coefficient alpha{Coefficient{0.0}};
    char host[HOST_NAME_LENGTH] = {};
};

/// How many records a buffer had to drop or overwrite since the last report. The sidecar writes one of these per
/// drain that observed a change, so a silently truncated experiment is impossible.
struct LossRecord
{
    RecordType type = RecordType::LOSS;
    MetricNodeId nodeId{MetricNodeId::INVALID};
    MetricRecordCount dropped{MetricRecordCount{0}};
    MetricRecordCount overwritten{MetricRecordCount{0}};
    MetricTimestampNs timeNs{MetricTimestampNs::INVALID};
};

static_assert(std::is_trivially_copyable_v<TaskRecord>, "TaskRecord must stay trivially copyable");
static_assert(std::is_trivially_copyable_v<PipelineRecord>, "PipelineRecord must stay trivially copyable");
static_assert(std::is_trivially_copyable_v<PlacementRecord>, "PlacementRecord must stay trivially copyable");
static_assert(std::is_trivially_copyable_v<PaymentRecord>, "PaymentRecord must stay trivially copyable");
static_assert(std::is_trivially_copyable_v<NodeRecord>, "NodeRecord must stay trivially copyable");
static_assert(std::is_trivially_copyable_v<LossRecord>, "LossRecord must stay trivially copyable");

}
