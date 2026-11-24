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
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

#include <unistd.h>

#include <Metrics/Metrics.hpp>
#include <Metrics/MetricsRecord.hpp>

#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>

namespace NES
{

class MetricsSinkTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("MetricsSinkTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("MetricsSinkTest test class SetUpTestCase.");
    }

protected:
    void SetUp() override
    {
        Testing::BaseUnitTest::SetUp();
        testDirectory = std::filesystem::temp_directory_path()
            / ("nes-metrics-sink-" + std::to_string(::getpid()) + "-" + std::to_string(counter.fetch_add(1)));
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

    [[nodiscard]] Metrics::MetricsConfig config(const bool enabled = true) const
    {
        Metrics::MetricsConfig metricsConfig;
        metricsConfig.enabled = enabled;
        metricsConfig.spoolDirectory = testDirectory;
        metricsConfig.nodeId = "worker-1";
        metricsConfig.nodeOrdinal = Metrics::MetricNodeId{1};
        metricsConfig.drainInterval = std::chrono::milliseconds(5);
        metricsConfig.taskCapacity = 64;
        return metricsConfig;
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

    [[nodiscard]] Metrics::TaskRecord taskRecord(const uint64_t taskId) const
    {
        Metrics::TaskRecord record;
        record.nodeId = Metrics::MetricNodeId{1};
        Metrics::assignQueryId(record.queryId, "q-7");
        record.pipelineId = PipelineId{3};
        record.taskId = Metrics::MetricTaskId{taskId};
        record.enqueueNs = Metrics::MetricTimestampNs{1'000};
        record.startNs = Metrics::MetricTimestampNs{2'000};
        record.endNs = Metrics::MetricTimestampNs{5'000};
        record.tuples = Metrics::MetricTupleCount{4};
        return record;
    }

    std::filesystem::path testDirectory;
    inline static std::atomic<uint32_t> counter{0};
};

TEST_F(MetricsSinkTest, WritesTaskRecordAsJsonLine)
{
    auto& pipeline = Metrics::MetricsPipeline::instance();
    pipeline.start(config());
    pipeline.record(taskRecord(9));
    pipeline.stop();

    const auto lines = readLines(testDirectory / "worker-1" / "task.jsonl");
    ASSERT_EQ(lines.size(), 1U);
    EXPECT_NE(lines[0].find(R"("type":"task")"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("queryId":"q-7")"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("pipelineId":3)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("taskId":9)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("onlineNs":4000)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("execNs":3000)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("tuples":4)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("ts":)"), std::string::npos);
}

TEST_F(MetricsSinkTest, AppendsToTheSameFixedFileAcrossRuns)
{
    auto& pipeline = Metrics::MetricsPipeline::instance();

    pipeline.start(config());
    pipeline.record(taskRecord(1));
    pipeline.stop();

    pipeline.start(config());
    pipeline.record(taskRecord(2));
    pipeline.stop();

    /// A fixed file name plus append mode is what lets LogTail follow the file by path.
    const auto lines = readLines(testDirectory / "worker-1" / "task.jsonl");
    ASSERT_EQ(lines.size(), 2U);
    EXPECT_NE(lines[0].find(R"("taskId":1)"), std::string::npos);
    EXPECT_NE(lines[1].find(R"("taskId":2)"), std::string::npos);
}

TEST_F(MetricsSinkTest, WritesPipelineOperatorIds)
{
    Metrics::PipelineRecord record;
    record.nodeId = Metrics::MetricNodeId{1};
    Metrics::assignQueryId(record.queryId, "q-7");
    record.pipelineId = PipelineId{3};
    record.isSink = true;
    record.operatorCount = Metrics::MetricOperatorCount{3};
    record.operatorIds[0] = OperatorId{11};
    record.operatorIds[1] = OperatorId{22};
    record.operatorIds[2] = OperatorId{33};

    auto& pipeline = Metrics::MetricsPipeline::instance();
    pipeline.start(config());
    pipeline.record(record);
    pipeline.stop();

    const auto lines = readLines(testDirectory / "worker-1" / "pipeline.jsonl");
    ASSERT_EQ(lines.size(), 1U);
    EXPECT_NE(lines[0].find(R"("type":"pipeline")"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("operatorIds":[11,22,33])"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("isSink":true)"), std::string::npos);
}

TEST_F(MetricsSinkTest, WritesPlacementAndPaymentRecords)
{
    Metrics::PlacementRecord placement;
    Metrics::assignQueryId(placement.queryId, "q-7");
    placement.phase = Metrics::PlacementRecord::Phase::PAYMENT;
    placement.durationNs = Metrics::MetricDurationNs{1'234};
    placement.opCount = Metrics::MetricOperatorCount{12};
    placement.gridSize = Metrics::MetricBidCount{10};
    placement.reruns = Metrics::MetricBidCount{10};

    Metrics::PaymentRecord payment;
    Metrics::assignQueryId(payment.queryId, "q-7");
    std::strncpy(payment.worker, "temporary:8080", Metrics::HOST_NAME_LENGTH - 1);
    payment.operatorId = OperatorId{42};
    payment.money = Payment{0.9};
    payment.unitReward = UnitReward{0.9};
    payment.allocatedCompute = ComputeCapacity{1};
    payment.nodeTotal = Payment{0.9};
    payment.alphaReported = Coefficient{0.5};

    auto& pipeline = Metrics::MetricsPipeline::instance();
    pipeline.start(config());
    pipeline.record(placement);
    pipeline.record(payment);
    pipeline.stop();

    const auto placementLines = readLines(testDirectory / "worker-1" / "placement.jsonl");
    ASSERT_EQ(placementLines.size(), 1U);
    EXPECT_NE(placementLines[0].find(R"("phase":"payment")"), std::string::npos);
    EXPECT_NE(placementLines[0].find(R"("durationNs":1234)"), std::string::npos);
    EXPECT_NE(placementLines[0].find(R"("reruns":10)"), std::string::npos);

    const auto paymentLines = readLines(testDirectory / "worker-1" / "payment.jsonl");
    ASSERT_EQ(paymentLines.size(), 1U);
    EXPECT_NE(paymentLines[0].find(R"("worker":"temporary:8080")"), std::string::npos);
    EXPECT_NE(paymentLines[0].find(R"("operatorId":42)"), std::string::npos);
    EXPECT_NE(paymentLines[0].find(R"("money":0.9)"), std::string::npos);
    EXPECT_NE(paymentLines[0].find(R"("alphaReported":0.5)"), std::string::npos);
}

TEST_F(MetricsSinkTest, WritesNodeRecordWithHost)
{
    Metrics::NodeRecord record;
    record.nodeId = Metrics::MetricNodeId{1};
    record.temporary = true;
    record.computeCapacity = ComputeCapacity{8};
    record.memoryCapacity = MemoryCapacity{1024};
    record.alpha = Coefficient{0.25};
    std::strncpy(record.host, "worker-1:8080", Metrics::HOST_NAME_LENGTH - 1);

    auto& pipeline = Metrics::MetricsPipeline::instance();
    pipeline.start(config());
    pipeline.record(record);
    pipeline.stop();

    const auto lines = readLines(testDirectory / "worker-1" / "node.jsonl");
    ASSERT_EQ(lines.size(), 1U);
    EXPECT_NE(lines[0].find(R"("host":"worker-1:8080")"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("temporary":true)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("alpha":0.25)"), std::string::npos);
}

TEST_F(MetricsSinkTest, CountsDroppedRecordsInTheLossFile)
{
    auto metricsConfig = config();
    metricsConfig.taskCapacity = 2;

    auto& pipeline = Metrics::MetricsPipeline::instance();
    pipeline.start(metricsConfig);
    for (uint64_t taskId = 0; taskId < 5; ++taskId)
    {
        pipeline.record(taskRecord(taskId));
    }
    EXPECT_EQ(pipeline.lossTotals().dropped.getRawValue(), 3U);
    pipeline.stop();

    const auto taskLines = readLines(testDirectory / "worker-1" / "task.jsonl");
    EXPECT_EQ(taskLines.size(), 2U);

    const auto lossLines = readLines(testDirectory / "worker-1" / "loss.jsonl");
    ASSERT_EQ(lossLines.size(), 1U);
    EXPECT_NE(lossLines[0].find(R"("dropped":3)"), std::string::npos);
}

/// The data plane may drop when it falls behind; the control and flow plane must not: a missing pipeline record breaks
/// the join with the task records, a missing payment record breaks the accounting.
TEST_F(MetricsSinkTest, ControlRecordsSurviveATaskRingOverflow)
{
    auto metricsConfig = config();
    metricsConfig.taskCapacity = 2;

    auto& pipeline = Metrics::MetricsPipeline::instance();
    pipeline.start(metricsConfig);

    for (uint64_t taskId = 0; taskId < 100; ++taskId)
    {
        pipeline.record(taskRecord(taskId));
    }

    for (uint64_t pipelineId = 1; pipelineId <= 3; ++pipelineId)
    {
        Metrics::PipelineRecord record;
        record.nodeId = Metrics::MetricNodeId{1};
        Metrics::assignQueryId(record.queryId, "q-7");
        record.pipelineId = PipelineId{pipelineId};
        record.operatorCount = Metrics::MetricOperatorCount{1};
        record.operatorIds[0] = OperatorId{42};
        record.timeNs = Metrics::MetricTimestampNs{1'000};
        pipeline.record(record);
    }

    Metrics::PlacementRecord placement;
    Metrics::assignQueryId(placement.queryId, "q-7");
    placement.phase = Metrics::PlacementRecord::Phase::BASELINE;
    placement.durationNs = Metrics::MetricDurationNs{1'000};
    placement.timeNs = Metrics::MetricTimestampNs{1'000};
    pipeline.record(placement);
    pipeline.record(placement);

    Metrics::PaymentRecord payment;
    Metrics::assignQueryId(payment.queryId, "q-7");
    std::strncpy(payment.worker, "temporary:8080", Metrics::HOST_NAME_LENGTH - 1);
    payment.timeNs = Metrics::MetricTimestampNs{1'000};
    pipeline.record(payment);

    Metrics::NodeRecord node;
    node.nodeId = Metrics::MetricNodeId{1};
    node.timeNs = Metrics::MetricTimestampNs{1'000};
    pipeline.record(node);

    EXPECT_EQ(pipeline.lossTotals().dropped.getRawValue(), 98U);
    pipeline.stop();

    EXPECT_EQ(readLines(testDirectory / "worker-1" / "task.jsonl").size(), 2U);
    EXPECT_EQ(readLines(testDirectory / "worker-1" / "pipeline.jsonl").size(), 3U);
    EXPECT_EQ(readLines(testDirectory / "worker-1" / "placement.jsonl").size(), 2U);
    EXPECT_EQ(readLines(testDirectory / "worker-1" / "payment.jsonl").size(), 1U);
    EXPECT_EQ(readLines(testDirectory / "worker-1" / "node.jsonl").size(), 1U);
}

TEST_F(MetricsSinkTest, DisabledPipelineWritesNothing)
{
    auto& pipeline = Metrics::MetricsPipeline::instance();
    pipeline.start(config(false));
    EXPECT_FALSE(pipeline.running());
    pipeline.record(taskRecord(1));
    pipeline.stop();

    EXPECT_FALSE(std::filesystem::exists(testDirectory / "worker-1" / "task.jsonl"));
}

}
