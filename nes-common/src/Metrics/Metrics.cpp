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

#include <Metrics/Metrics.hpp>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <limits>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

#include <Metrics/ControlRecordQueue.hpp>
#include <Metrics/MetricsSink.hpp>

namespace NES::Metrics
{

struct MetricsPipeline::Impl
{
    struct ThreadBuffer
    {
        explicit ThreadBuffer(const MetricsConfig& config) : tasks(config.taskCapacity, config.overflowPolicy) { }

        /// Data plane: best effort, may drop when the sidecar falls behind.
        RingBuffer<TaskRecord> tasks;
        /// Control and flow plane: lossless.
        ControlRecordQueue control;
        /// Last loss values the sidecar reported to the spool. Guarded by `drainMutex`.
        MetricRecordCount reportedDropped{MetricRecordCount{0}};
        MetricRecordCount reportedOverwritten{MetricRecordCount{0}};
    };

    /// Returns the calling thread's rings. A buffer is created once per configuration generation, so a restart with a
    /// different capacity takes effect without ever handing out a pointer the registry stopped owning.
    ThreadBuffer& bufferForCurrentThread()
    {
        static thread_local std::shared_ptr<ThreadBuffer> buffer;
        static thread_local uint64_t bufferGeneration = std::numeric_limits<uint64_t>::max();

        const auto currentGeneration = generation.load(std::memory_order_acquire);
        if (buffer and bufferGeneration == currentGeneration)
        {
            return *buffer;
        }

        std::lock_guard lock(buffersMutex);
        buffer = std::make_shared<ThreadBuffer>(config);
        bufferGeneration = generation.load(std::memory_order_acquire);
        buffers.push_back(buffer);
        return *buffer;
    }

    void drainAll()
    {
        std::lock_guard drainLock(drainMutex);
        drainAllLocked();
    }

    /// Requires `drainMutex`.
    void drainAllLocked();

    /// Requires `drainMutex`.
    void reportLoss(ThreadBuffer& buffer, uint64_t steadyNs, uint64_t wallMs);

    mutable std::mutex buffersMutex;
    std::vector<std::shared_ptr<ThreadBuffer>> buffers;
    MetricsConfig config;

    /// Serializes all access to the spool and to the per-buffer loss bookkeeping.
    std::mutex drainMutex;
    std::unique_ptr<JsonlSpool> spool;

    /// Bumped whenever the configuration changes, so each thread picks up new ring capacities on its next record.
    std::atomic<uint64_t> generation{0};
    std::mutex waitMutex;
    std::condition_variable waitCondition;
    std::atomic<bool> stopRequested{false};
    std::thread sidecarThread;
};

namespace
{

MetricWallClockMs wallMilliseconds()
{
    return MetricWallClockMs{static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count())};
}

/// Maps a steady-clock record timestamp onto the wall clock observed at drain time.
MetricWallClockMs toWallMilliseconds(const MetricTimestampNs record, const MetricTimestampNs steadyNow, const MetricWallClockMs wallNow)
{
    const auto recordNs = record.getRawValue();
    const auto nowNs = steadyNow.getRawValue();
    if (recordNs >= nowNs)
    {
        return wallNow;
    }
    return MetricWallClockMs{wallNow.getRawValue() - (nowNs - recordNs) / 1'000'000ULL};
}

}

void MetricsPipeline::Impl::drainAllLocked()
{
    if (not spool)
    {
        return;
    }

    std::vector<std::shared_ptr<ThreadBuffer>> snapshot;
    MetricNodeId nodeOrdinal{MetricNodeId::INVALID};
    {
        std::lock_guard lock(buffersMutex);
        snapshot = buffers;
        nodeOrdinal = config.nodeOrdinal;
    }

    const auto steadyNow = Metrics::steadyNowNs();
    const auto wallNowMs = wallMilliseconds();

    for (const auto& buffer : snapshot)
    {
        TaskRecord task;
        while (buffer->tasks.tryPop(task))
        {
            spool->append(task, toWallMilliseconds(task.endNs, steadyNow, wallNowMs));
        }

        std::vector<ControlRecord> controlRecords;
        buffer->control.drainInto(controlRecords);
        for (const auto& record : controlRecords)
        {
            std::visit([&](const auto& typed) { spool->append(typed, toWallMilliseconds(typed.timeNs, steadyNow, wallNowMs)); }, record);
        }

        /// Only the data plane can lose records; the control queue is unbounded.
        const auto dropped = buffer->tasks.dropped();
        const auto overwritten = buffer->tasks.overwritten();
        if (dropped != buffer->reportedDropped.getRawValue() or overwritten != buffer->reportedOverwritten.getRawValue())
        {
            LossRecord loss;
            loss.nodeId = nodeOrdinal;
            loss.dropped = MetricRecordCount{dropped - buffer->reportedDropped.getRawValue()};
            loss.overwritten = MetricRecordCount{overwritten - buffer->reportedOverwritten.getRawValue()};
            loss.timeNs = steadyNow;
            spool->append(loss, toWallMilliseconds(loss.timeNs, steadyNow, wallNowMs));
            buffer->reportedDropped = MetricRecordCount{dropped};
            buffer->reportedOverwritten = MetricRecordCount{overwritten};
        }
    }

    spool->flush();
}

MetricsPipeline& MetricsPipeline::instance()
{
    static MetricsPipeline metrics;
    return metrics;
}

MetricsPipeline::MetricsPipeline() : impl(std::make_unique<Impl>())
{
}

MetricsPipeline::~MetricsPipeline()
{
    stop();
}

MetricsConfig MetricsPipeline::config() const
{
    std::lock_guard lock(impl->buffersMutex);
    return impl->config;
}

void MetricsPipeline::start(const MetricsConfig& newConfig)
{
    stop();

    {
        std::lock_guard lock(impl->buffersMutex);
        impl->buffers.clear();
        impl->config = newConfig;
        impl->generation.fetch_add(1, std::memory_order_release);
    }

    if (not newConfig.enabled)
    {
        return;
    }

    impl->spool = std::make_unique<JsonlSpool>(newConfig.spoolDirectory, newConfig.nodeId);
    impl->stopRequested.store(false, std::memory_order_release);
    cachedNodeOrdinal.store(newConfig.nodeOrdinal.getRawValue(), std::memory_order_relaxed);
    enabled.store(true, std::memory_order_release);

    const auto interval = newConfig.drainInterval;
    impl->sidecarThread = std::thread(
        [this, interval]
        {
            while (true)
            {
                {
                    std::unique_lock lock(impl->waitMutex);
                    impl->waitCondition.wait_for(lock, interval, [this] { return impl->stopRequested.load(std::memory_order_acquire); });
                }
                const bool stopping = impl->stopRequested.load(std::memory_order_acquire);
                impl->drainAll();
                if (stopping)
                {
                    return;
                }
            }
        });
}

void MetricsPipeline::stop()
{
    enabled.store(false, std::memory_order_release);
    impl->stopRequested.store(true, std::memory_order_release);
    impl->waitCondition.notify_all();
    if (impl->sidecarThread.joinable())
    {
        impl->sidecarThread.join();
    }

    /// The final drain happens after the sidecar stopped, so a short-lived experiment still loses nothing.
    std::lock_guard drainLock(impl->drainMutex);
    impl->drainAllLocked();
    if (impl->spool)
    {
        impl->spool->flush();
        impl->spool.reset();
    }
    impl->stopRequested.store(false, std::memory_order_release);
}

void MetricsPipeline::drainNow()
{
    impl->drainAll();
}

void MetricsPipeline::recordImpl(const TaskRecord& record)
{
    impl->bufferForCurrentThread().tasks.push(record);
}

void MetricsPipeline::recordImpl(const PipelineRecord& record)
{
    impl->bufferForCurrentThread().control.push(record);
}

void MetricsPipeline::recordImpl(const PlacementRecord& record)
{
    impl->bufferForCurrentThread().control.push(record);
}

void MetricsPipeline::recordImpl(const PaymentRecord& record)
{
    impl->bufferForCurrentThread().control.push(record);
}

void MetricsPipeline::recordImpl(const NodeRecord& record)
{
    impl->bufferForCurrentThread().control.push(record);
}

MetricsPipeline::LossTotals MetricsPipeline::lossTotals() const
{
    uint64_t dropped = 0;
    uint64_t overwritten = 0;
    std::lock_guard lock(impl->buffersMutex);
    for (const auto& buffer : impl->buffers)
    {
        dropped += buffer->tasks.dropped();
        overwritten += buffer->tasks.overwritten();
    }
    return LossTotals{MetricRecordCount{dropped}, MetricRecordCount{overwritten}};
}

}
