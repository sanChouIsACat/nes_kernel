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

#include <Metrics/MetricsSink.hpp>

#include <array>
#include <cstring>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

#include <fmt/format.h>

namespace NES::Metrics
{
namespace
{

constexpr std::array<const char*, 6> FILE_NAMES{
    "node.jsonl", "task.jsonl", "pipeline.jsonl", "placement.jsonl", "payment.jsonl", "loss.jsonl"};

const char* fileNameFor(const RecordType type)
{
    switch (type)
    {
        case RecordType::NODE:
            return FILE_NAMES[0];
        case RecordType::TASK:
            return FILE_NAMES[1];
        case RecordType::PIPELINE:
            return FILE_NAMES[2];
        case RecordType::PLACEMENT:
            return FILE_NAMES[3];
        case RecordType::PAYMENT:
            return FILE_NAMES[4];
        case RecordType::LOSS:
            return FILE_NAMES[5];
    }
    std::unreachable();
}

const char* phaseName(const PlacementRecord::Phase phase)
{
    switch (phase)
    {
        case PlacementRecord::Phase::TOTAL:
            return "total";
        case PlacementRecord::Phase::BASELINE:
            return "baseline";
        case PlacementRecord::Phase::ELIGIBILITY:
            return "eligibility";
        case PlacementRecord::Phase::KNAPSACK:
            return "knapsack";
        case PlacementRecord::Phase::PAYMENT:
            return "payment";
        case PlacementRecord::Phase::DECOMPOSE:
            return "decompose";
    }
    std::unreachable();
}

std::string text(const char* field, const size_t capacity)
{
    return std::string(field, ::strnlen(field, capacity));
}

std::string operatorIdList(const PipelineRecord& record)
{
    std::string ids;
    for (uint32_t index = 0; index < record.operatorCount.getRawValue(); ++index)
    {
        if (index > 0)
        {
            ids.push_back(',');
        }
        ids.append(std::to_string(record.operatorIds[index].getRawValue()));
    }
    return ids;
}

std::string toJson(const TaskRecord& record, const MetricWallClockMs ts)
{
    return fmt::format(
        R"({{"ts":{},"type":"task","nodeId":{},"queryId":"{}","pipelineId":{},"taskId":{},"enqueueNs":{},"startNs":{},"endNs":{},"onlineNs":{},"execNs":{},"tuples":{}}})",
        ts.getRawValue(),
        record.nodeId.getRawValue(),
        text(record.queryId, QUERY_ID_LENGTH),
        record.pipelineId.getRawValue(),
        record.taskId.getRawValue(),
        record.enqueueNs.getRawValue(),
        record.startNs.getRawValue(),
        record.endNs.getRawValue(),
        record.onlineNs().getRawValue(),
        record.execNs().getRawValue(),
        record.tuples.getRawValue());
}

std::string toJson(const PipelineRecord& record, const MetricWallClockMs ts)
{
    return fmt::format(
        R"({{"ts":{},"type":"pipeline","nodeId":{},"queryId":"{}","pipelineId":{},"operatorCount":{},"operatorIds":[{}],"isSink":{},"truncated":{}}})",
        ts.getRawValue(),
        record.nodeId.getRawValue(),
        text(record.queryId, QUERY_ID_LENGTH),
        record.pipelineId.getRawValue(),
        record.operatorCount.getRawValue(),
        operatorIdList(record),
        record.isSink,
        record.truncated);
}

std::string toJson(const PlacementRecord& record, const MetricWallClockMs ts)
{
    return fmt::format(
        R"({{"ts":{},"type":"placement","queryId":"{}","phase":"{}","durationNs":{},"opCount":{},"nodeCount":{},"tempNodeCount":{},"gridSize":{},"reruns":{},"feasible":{}}})",
        ts.getRawValue(),
        text(record.queryId, QUERY_ID_LENGTH),
        phaseName(record.phase),
        record.durationNs.getRawValue(),
        record.opCount.getRawValue(),
        record.nodeCount.getRawValue(),
        record.tempNodeCount.getRawValue(),
        record.gridSize.getRawValue(),
        record.reruns.getRawValue(),
        record.feasible);
}

std::string toJson(const PaymentRecord& record, const MetricWallClockMs ts)
{
    return fmt::format(
        R"({{"ts":{},"type":"payment","queryId":"{}","worker":"{}","operatorId":{},"money":{},"unitReward":{},"allocatedCompute":{},"nodeTotal":{},"alphaReported":{},"paymentMs":{}}})",
        ts.getRawValue(),
        text(record.queryId, QUERY_ID_LENGTH),
        text(record.worker, HOST_NAME_LENGTH),
        record.operatorId.getRawValue(),
        record.money.getRawValue(),
        record.unitReward.getRawValue(),
        record.allocatedCompute.getRawValue(),
        record.nodeTotal.getRawValue(),
        record.alphaReported.getRawValue(),
        static_cast<double>(record.paymentNs.getRawValue()) / 1'000'000.0);
}

std::string toJson(const NodeRecord& record, const MetricWallClockMs ts)
{
    return fmt::format(
        R"({{"ts":{},"type":"node","nodeId":{},"host":"{}","temporary":{},"computeCapacity":{},"memoryCapacity":{},"alpha":{}}})",
        ts.getRawValue(),
        record.nodeId.getRawValue(),
        text(record.host, HOST_NAME_LENGTH),
        record.temporary,
        record.computeCapacity.getRawValue(),
        record.memoryCapacity.getRawValue(),
        record.alpha.getRawValue());
}

std::string toJson(const LossRecord& record, const MetricWallClockMs ts)
{
    return fmt::format(
        R"({{"ts":{},"type":"loss","nodeId":{},"dropped":{},"overwritten":{}}})",
        ts.getRawValue(),
        record.nodeId.getRawValue(),
        record.dropped.getRawValue(),
        record.overwritten.getRawValue());
}

}

JsonlSpool::JsonlSpool(std::filesystem::path directory, std::string nodeId) : baseDirectory(std::move(directory) / nodeId)
{
    std::error_code error;
    std::filesystem::create_directories(baseDirectory, error);
    if (error)
    {
        throw std::runtime_error(fmt::format("cannot create metrics spool directory '{}': {}", baseDirectory.string(), error.message()));
    }

    openStream(taskStream, RecordType::TASK);
    openStream(pipelineStream, RecordType::PIPELINE);
    openStream(placementStream, RecordType::PLACEMENT);
    openStream(paymentStream, RecordType::PAYMENT);
    openStream(nodeStream, RecordType::NODE);
    openStream(lossStream, RecordType::LOSS);
}

void JsonlSpool::openStream(std::ofstream& stream, const RecordType type)
{
    const auto path = fileFor(type);
    stream.open(path, std::ios::out | std::ios::app);
    if (not stream.is_open())
    {
        throw std::runtime_error(fmt::format("cannot open metrics spool file '{}'", path.string()));
    }
}

std::filesystem::path JsonlSpool::fileFor(const RecordType type) const
{
    return baseDirectory / fileNameFor(type);
}

std::ofstream& JsonlSpool::streamFor(const RecordType type)
{
    switch (type)
    {
        case RecordType::TASK:
            return taskStream;
        case RecordType::PIPELINE:
            return pipelineStream;
        case RecordType::PLACEMENT:
            return placementStream;
        case RecordType::PAYMENT:
            return paymentStream;
        case RecordType::NODE:
            return nodeStream;
        case RecordType::LOSS:
            return lossStream;
    }
    std::unreachable();
}

void JsonlSpool::append(const TaskRecord& record, const MetricWallClockMs wallTs)
{
    streamFor(RecordType::TASK) << toJson(record, wallTs) << '\n';
}

void JsonlSpool::append(const PipelineRecord& record, const MetricWallClockMs wallTs)
{
    streamFor(RecordType::PIPELINE) << toJson(record, wallTs) << '\n';
}

void JsonlSpool::append(const PlacementRecord& record, const MetricWallClockMs wallTs)
{
    streamFor(RecordType::PLACEMENT) << toJson(record, wallTs) << '\n';
}

void JsonlSpool::append(const PaymentRecord& record, const MetricWallClockMs wallTs)
{
    streamFor(RecordType::PAYMENT) << toJson(record, wallTs) << '\n';
}

void JsonlSpool::append(const NodeRecord& record, const MetricWallClockMs wallTs)
{
    streamFor(RecordType::NODE) << toJson(record, wallTs) << '\n';
}

void JsonlSpool::append(const LossRecord& record, const MetricWallClockMs wallTs)
{
    streamFor(RecordType::LOSS) << toJson(record, wallTs) << '\n';
}

void JsonlSpool::flush()
{
    taskStream.flush();
    pipelineStream.flush();
    placementStream.flush();
    paymentStream.flush();
    nodeStream.flush();
    lossStream.flush();
}

}
