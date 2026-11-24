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

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>

#include <Metrics/MetricsRecord.hpp>
#include <Metrics/MetricsTypes.hpp>
#include <Metrics/RingBuffer.hpp>

namespace NES::Metrics
{

/// Monotonic clock reading used for every record timestamp on the hot path.
inline MetricTimestampNs steadyNowNs()
{
    return MetricTimestampNs{static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count())};
}

struct MetricsConfig
{
    /// When false, every `record()` call is a single atomic load and returns.
    bool enabled = false;
    /// Records land in `<spoolDirectory>/<nodeId>/*.jsonl`.
    std::filesystem::path spoolDirectory;
    std::string nodeId = "node";
    /// Numeric node id written into the records.
    MetricNodeId nodeOrdinal{MetricNodeId{0}};
    /// Capacity of the per-thread data-plane ring. One record is written per task (one 4 KiB buffer); the control- and
    /// flow-plane records live in an unbounded, lossless queue and are not subject to this limit.
    size_t taskCapacity = 1u << 16;
    std::chrono::milliseconds drainInterval{10};
    OverflowPolicy overflowPolicy = OverflowPolicy::DROP_NEWEST;
};

/// Process-wide metrics pipeline: hot threads push fixed-size records into per-thread rings, one sidecar thread
/// timestamps them with the wall clock and appends them to the spool.
///
/// `record()` is safe to call from any thread, including when the metrics pipeline is not running.
class MetricsPipeline
{
public:
    static MetricsPipeline& instance();

    /// Starts the sidecar thread. Idempotent: a running pipeline is stopped first. A disabled config only disables
    /// record collection; `stop()` remains valid.
    void start(const MetricsConfig& config);
    /// Stops the sidecar thread, drains whatever is still buffered, flushes, and closes the spool.
    void stop();

    [[nodiscard]] bool running() const { return enabled.load(std::memory_order_acquire); }

    [[nodiscard]] MetricsConfig config() const;

    /// Numeric node id of the active configuration, so the hot path can fill a record without copying the config.
    [[nodiscard]] MetricNodeId nodeOrdinal() const { return MetricNodeId{cachedNodeOrdinal.load(std::memory_order_relaxed)}; }

    void record(const TaskRecord& record) { recordIfEnabled(record); }

    void record(const PipelineRecord& record) { recordIfEnabled(record); }

    void record(const PlacementRecord& record) { recordIfEnabled(record); }

    void record(const PaymentRecord& record) { recordIfEnabled(record); }

    void record(const NodeRecord& record) { recordIfEnabled(record); }

    /// Drains every thread buffer into the spool synchronously. Used by tests and by shutdown.
    void drainNow();

    struct LossTotals
    {
        MetricRecordCount dropped{MetricRecordCount{0}};
        MetricRecordCount overwritten{MetricRecordCount{0}};
    };

    /// Totals over all thread buffers, useful to verify that an experiment did not lose records silently.
    [[nodiscard]] LossTotals lossTotals() const;

private:
    MetricsPipeline();
    ~MetricsPipeline();

    MetricsPipeline(const MetricsPipeline&) = delete;
    MetricsPipeline& operator=(const MetricsPipeline&) = delete;
    MetricsPipeline(MetricsPipeline&&) = delete;
    MetricsPipeline& operator=(MetricsPipeline&&) = delete;

    template <typename Record>
    void recordIfEnabled(const Record& record)
    {
        if (not enabled.load(std::memory_order_relaxed))
        {
            return;
        }
        recordImpl(record);
    }

    void recordImpl(const TaskRecord& record);
    void recordImpl(const PipelineRecord& record);
    void recordImpl(const PlacementRecord& record);
    void recordImpl(const PaymentRecord& record);
    void recordImpl(const NodeRecord& record);

    std::atomic<bool> enabled{false};
    std::atomic<uint32_t> cachedNodeOrdinal{0};
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
