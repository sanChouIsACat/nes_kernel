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
#include <filesystem>
#include <fstream>
#include <string>

#include <Metrics/MetricsRecord.hpp>

namespace NES::Metrics
{

/// Appends records as JSON lines to one fixed file per record kind under `<directory>/<nodeId>/`.
///
/// The file names are fixed (`task.jsonl`, `pipeline.jsonl`, ...) instead of rotated, so that a file collector such as
/// Aliyun LogTail can follow a stable path without having to track inodes across renames. The sidecar calls
/// `flush()` once per drain, so a tailer sees records within one drain interval.
class JsonlSpool
{
public:
    JsonlSpool(std::filesystem::path directory, std::string nodeId);

    JsonlSpool(const JsonlSpool&) = delete;
    JsonlSpool& operator=(const JsonlSpool&) = delete;
    JsonlSpool(JsonlSpool&&) = delete;
    JsonlSpool& operator=(JsonlSpool&&) = delete;
    ~JsonlSpool() = default;

    void append(const TaskRecord& record, MetricWallClockMs wallTs);
    void append(const PipelineRecord& record, MetricWallClockMs wallTs);
    void append(const PlacementRecord& record, MetricWallClockMs wallTs);
    void append(const PaymentRecord& record, MetricWallClockMs wallTs);
    void append(const NodeRecord& record, MetricWallClockMs wallTs);
    void append(const LossRecord& record, MetricWallClockMs wallTs);

    void flush();

    [[nodiscard]] const std::filesystem::path& directory() const { return baseDirectory; }

    [[nodiscard]] std::filesystem::path fileFor(RecordType type) const;

private:
    std::ofstream& streamFor(RecordType type);
    void openStream(std::ofstream& stream, RecordType type);

    std::filesystem::path baseDirectory;
    std::ofstream taskStream;
    std::ofstream pipelineStream;
    std::ofstream placementStream;
    std::ofstream paymentStream;
    std::ofstream nodeStream;
    std::ofstream lossStream;
};

}
