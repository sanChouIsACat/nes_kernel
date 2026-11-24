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
#include <Metrics/MetricsRuntime.hpp>

#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>

namespace NES
{

/// The worker and the coordinator start and stop the process-wide pipeline through this helper.
class MetricsRuntimeTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("MetricsRuntimeTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("MetricsRuntimeTest test class SetUpTestCase.");
    }

protected:
    void SetUp() override
    {
        BaseUnitTest::SetUp();
        spoolDirectory = std::filesystem::temp_directory_path()
            / ("nes-metrics-runtime-" + std::to_string(::getpid()) + "-" + std::to_string(counter.fetch_add(1)));
        std::error_code error;
        std::filesystem::remove_all(spoolDirectory, error);
    }

    void TearDown() override
    {
        Metrics::MetricsRuntime::stop();
        std::error_code error;
        std::filesystem::remove_all(spoolDirectory, error);
        BaseUnitTest::TearDown();
    }

    [[nodiscard]] Metrics::MetricsConfig config(const bool enabled = true) const
    {
        Metrics::MetricsConfig metricsConfig;
        metricsConfig.enabled = enabled;
        metricsConfig.spoolDirectory = spoolDirectory;
        metricsConfig.nodeId = "worker-1";
        metricsConfig.nodeOrdinal = Metrics::MetricNodeId{3};
        metricsConfig.drainInterval = std::chrono::milliseconds(5);
        return metricsConfig;
    }

    [[nodiscard]] static Metrics::NodeRecord node()
    {
        Metrics::NodeRecord record;
        std::strncpy(record.host, "worker-1:8080", Metrics::HOST_NAME_LENGTH - 1);
        record.temporary = true;
        record.computeCapacity = ComputeCapacity{4};
        record.memoryCapacity = MemoryCapacity{1024};
        record.alpha = Coefficient{0.25};
        return record;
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

    std::filesystem::path spoolDirectory;
    inline static std::atomic<uint32_t> counter{0};
};

TEST_F(MetricsRuntimeTest, WritesTheNodeRecordOnStart)
{
    Metrics::MetricsRuntime::start(config(), node());
    Metrics::MetricsRuntime::stop();

    const auto lines = readLines(spoolDirectory / "worker-1" / "node.jsonl");
    ASSERT_EQ(lines.size(), 1U);
    EXPECT_NE(lines[0].find(R"("nodeId":3)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("host":"worker-1:8080")"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("temporary":true)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("computeCapacity":4)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("alpha":0.25)"), std::string::npos);
}

TEST_F(MetricsRuntimeTest, DoesNothingWhenDisabled)
{
    Metrics::MetricsRuntime::start(config(false), node());
    Metrics::MetricsRuntime::stop();

    EXPECT_FALSE(std::filesystem::exists(spoolDirectory / "worker-1" / "node.jsonl"));
}

}
