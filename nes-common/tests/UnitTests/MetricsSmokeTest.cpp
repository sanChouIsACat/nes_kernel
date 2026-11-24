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

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include <unistd.h>

#include <Metrics/Metrics.hpp>

#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>

namespace NES
{

/// End-to-end smoke tests: they exercise the whole pipeline (hot path -> ring buffer -> sidecar thread -> spool file)
/// the way an experiment uses it, including the asynchronous drain that no unit test above covers.
class MetricsSmokeTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("MetricsSmokeTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("MetricsSmokeTest test class SetUpTestCase.");
    }

protected:
    void SetUp() override
    {
        Testing::BaseUnitTest::SetUp();
        testDirectory = std::filesystem::temp_directory_path()
            / ("nes-metrics-smoke-" + std::to_string(::getpid()) + "-" + std::to_string(counter.fetch_add(1)));
        std::error_code error;
        std::filesystem::remove_all(testDirectory, error);
    }

    void TearDown() override
    {
        Metrics::MetricsPipeline::instance().stop();
        std::error_code error;
        std::filesystem::remove_all(testDirectory, error);
        Testing::BaseUnitTest::TearDown();
    }

    [[nodiscard]] Metrics::MetricsConfig config() const
    {
        Metrics::MetricsConfig metricsConfig;
        metricsConfig.enabled = true;
        metricsConfig.spoolDirectory = testDirectory;
        metricsConfig.nodeId = "worker-1";
        metricsConfig.nodeOrdinal = Metrics::MetricNodeId{1};
        metricsConfig.drainInterval = std::chrono::milliseconds(5);
        metricsConfig.taskCapacity = 1u << 14;
        return metricsConfig;
    }

    [[nodiscard]] size_t countLines(const std::filesystem::path& path) const
    {
        std::ifstream stream(path);
        size_t lines = 0;
        std::string line;
        while (std::getline(stream, line))
        {
            ++lines;
        }
        return lines;
    }

    [[nodiscard]] std::vector<std::string> readLines(const std::filesystem::path& path) const
    {
        std::vector<std::string> lines;
        std::ifstream stream(path);
        std::string line;
        while (std::getline(stream, line))
        {
            lines.push_back(line);
        }
        return lines;
    }

    [[nodiscard]] Metrics::TaskRecord taskRecord(const uint32_t nodeId, const uint64_t taskId) const
    {
        Metrics::TaskRecord record;
        record.nodeId = Metrics::MetricNodeId{nodeId};
        Metrics::assignQueryId(record.queryId, "q-1");
        record.pipelineId = PipelineId{2};
        record.taskId = Metrics::MetricTaskId{taskId};
        record.enqueueNs = Metrics::MetricTimestampNs{1'000};
        record.startNs = Metrics::MetricTimestampNs{2'000};
        record.endNs = Metrics::MetricTimestampNs{5'000};
        record.tuples = Metrics::MetricTupleCount{8};
        return record;
    }

    std::filesystem::path testDirectory;
    inline static std::atomic<uint32_t> counter{0};
};

TEST_F(MetricsSmokeTest, SidecarDrainsWithoutAnExplicitDrain)
{
    auto& pipeline = Metrics::MetricsPipeline::instance();
    pipeline.start(config());

    for (uint64_t taskId = 0; taskId < 100; ++taskId)
    {
        pipeline.record(taskRecord(0, taskId));
    }

    const auto taskFile = testDirectory / "worker-1" / "task.jsonl";
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < deadline and countLines(taskFile) < 100)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    EXPECT_EQ(countLines(taskFile), 100U);
    pipeline.stop();
}

TEST_F(MetricsSmokeTest, FourThreadsRecordAllTheirTasks)
{
    constexpr uint32_t threadCount = 4;
    constexpr uint64_t tasksPerThread = 5'000;

    auto& pipeline = Metrics::MetricsPipeline::instance();
    pipeline.start(config());

    std::vector<std::thread> workers;
    workers.reserve(threadCount);
    for (uint32_t nodeId = 0; nodeId < threadCount; ++nodeId)
    {
        workers.emplace_back(
            [this, &pipeline, nodeId]
            {
                for (uint64_t taskId = 0; taskId < tasksPerThread; ++taskId)
                {
                    pipeline.record(taskRecord(nodeId, taskId));
                }
            });
    }
    for (auto& worker : workers)
    {
        worker.join();
    }
    pipeline.stop();

    const auto taskFile = testDirectory / "worker-1" / "task.jsonl";
    EXPECT_EQ(countLines(taskFile), threadCount * tasksPerThread);

    const auto losses = pipeline.lossTotals();
    EXPECT_EQ(losses.dropped.getRawValue(), 0U);
    EXPECT_EQ(losses.overwritten.getRawValue(), 0U);

    const auto lines = readLines(taskFile);
    ASSERT_FALSE(lines.empty());
    EXPECT_NE(lines.front().find(R"("type":"task")"), std::string::npos);
    EXPECT_NE(lines.back().find(R"("type":"task")"), std::string::npos);
}

}
