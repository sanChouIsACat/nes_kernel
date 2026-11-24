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
#include <unordered_set>
#include <vector>

#include <unistd.h>

#include <Metrics/Metrics.hpp>

#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <QueryEngineTestingInfrastructure.hpp>

namespace NES::Testing
{

/// Smoke test for the engine wiring: run a real query through the query engine with the metrics pipeline enabled and
/// verify that the spool contains one well-formed task record per executed task.
class MetricsIntegrationTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("MetricsIntegrationTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("MetricsIntegrationTest test class SetUpTestCase.");
    }

protected:
    void SetUp() override
    {
        BaseUnitTest::SetUp();
        spoolDirectory = std::filesystem::temp_directory_path()
            / ("nes-metrics-engine-" + std::to_string(::getpid()) + "-" + std::to_string(counter.fetch_add(1)));
        std::error_code error;
        std::filesystem::remove_all(spoolDirectory, error);
    }

    void TearDown() override
    {
        Metrics::MetricsPipeline::instance().stop();
        std::error_code error;
        std::filesystem::remove_all(spoolDirectory, error);
        BaseUnitTest::TearDown();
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

    /// Returns the string value of `"field":"<value>"` inside one spool line, or an empty string when absent.
    [[nodiscard]] static std::string stringField(const std::string& line, const std::string& name)
    {
        const auto key = "\"" + name + "\":\"";
        const auto position = line.find(key);
        if (position == std::string::npos)
        {
            return {};
        }
        const auto valueStart = position + key.size();
        const auto valueEnd = line.find('"', valueStart);
        if (valueEnd == std::string::npos)
        {
            return {};
        }
        return line.substr(valueStart, valueEnd - valueStart);
    }

    /// Returns the numeric value of `"field":<value>` inside one spool line, or 0 when the field is absent.
    [[nodiscard]] static uint64_t numericField(const std::string& line, const std::string& name)
    {
        const auto key = "\"" + name + "\":";
        const auto position = line.find(key);
        if (position == std::string::npos)
        {
            return 0;
        }
        return std::stoull(line.substr(position + key.size()));
    }

    std::filesystem::path spoolDirectory;
    inline static std::atomic<uint32_t> counter{0};
};

TEST_F(MetricsIntegrationTest, WritesOneTaskRecordPerExecutedTask)
{
    Metrics::MetricsConfig config;
    config.enabled = true;
    config.spoolDirectory = spoolDirectory;
    config.nodeId = "test-node";
    config.nodeOrdinal = Metrics::MetricNodeId{3};
    config.drainInterval = std::chrono::milliseconds(5);
    config.taskCapacity = 1u << 12;

    auto& metrics = Metrics::MetricsPipeline::instance();
    metrics.start(config);

    QueryId queryId = INVALID_QUERY_ID;
    {
        TestingHarness test;
        auto builder = test.buildNewQuery();
        auto source = builder.addSource();
        auto pipeline = builder.addSink({source});
        auto query = test.addNewQuery(std::move(builder), DistributedQueryId("metrics-test-query"));
        queryId = query->queryId;
        auto ctrl = test.sourceControls[source];

        test.expectQueryStatusEvents(queryId, {QueryStatus::Started, QueryStatus::Running});
        test.start();
        test.startQuery(std::move(query));
        ASSERT_TRUE(ctrl->waitUntilOpened());
        ctrl->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
        ASSERT_TRUE(test.sinkControls[pipeline]->waitForNumberOfReceivedBuffersOrMore(1));
        ASSERT_TRUE(test.waitForQepRunning(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
        test.stop();
    }

    metrics.stop();

    const auto lines = readLines(spoolDirectory / "test-node" / "task.jsonl");
    ASSERT_FALSE(lines.empty());

    /// The spool must identify the stream query, i.e., the distributed id, never the worker-local id.
    const auto expectedQueryId = queryId.getDistributedQueryId().getRawValue();
    EXPECT_NE(expectedQueryId, queryId.getLocalQueryId().getRawValue());
    for (const auto& line : lines)
    {
        EXPECT_NE(line.find(R"("type":"task")"), std::string::npos);
        EXPECT_NE(line.find(R"("nodeId":3)"), std::string::npos);
        EXPECT_NE(line.find("\"queryId\":\"" + expectedQueryId + "\""), std::string::npos);
        EXPECT_NE(line.find(R"("pipelineId":)"), std::string::npos);

        /// The task timing must be causally ordered and the in-flight time must be the difference of both stamps.
        const auto enqueueNs = numericField(line, "enqueueNs");
        const auto startNs = numericField(line, "startNs");
        const auto endNs = numericField(line, "endNs");
        const auto onlineNs = numericField(line, "onlineNs");
        EXPECT_GT(enqueueNs, 0U);
        EXPECT_LE(enqueueNs, startNs);
        EXPECT_LE(startNs, endNs);
        EXPECT_EQ(onlineNs, endNs - enqueueNs);
    }

    /// Every task record must reference a pipeline that has a metadata record, otherwise A3 cannot join both.
    const auto pipelineLines = readLines(spoolDirectory / "test-node" / "pipeline.jsonl");
    ASSERT_FALSE(pipelineLines.empty());

    std::unordered_set<std::string> knownPipelineIds;
    for (const auto& line : pipelineLines)
    {
        EXPECT_NE(line.find(R"("type":"pipeline")"), std::string::npos);
        EXPECT_EQ(stringField(line, "queryId"), expectedQueryId);
        EXPECT_NE(line.find(R"("operatorCount":)"), std::string::npos);
        EXPECT_NE(line.find(R"("operatorIds":[)"), std::string::npos);
        knownPipelineIds.insert(std::to_string(numericField(line, "pipelineId")));
    }
    /// The harness builds synthetic pipelines without physical operators, so the operator ids themselves are covered
    /// by the pipelining phase test; here we only require that every executed pipeline has a metadata record.
    EXPECT_FALSE(knownPipelineIds.empty());
    for (const auto& line : lines)
    {
        EXPECT_TRUE(knownPipelineIds.contains(std::to_string(numericField(line, "pipelineId"))));
    }

    EXPECT_EQ(metrics.lossTotals().dropped.getRawValue(), 0U);
    EXPECT_EQ(metrics.lossTotals().overwritten.getRawValue(), 0U);
}

}
