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
#include <filesystem>
#include <fstream>
#include <string>
#include <utility>
#include <vector>

#include <unistd.h>

#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Metrics/Metrics.hpp>
#include <Placement/PlacementInput.hpp>
#include <Placement/PlacementMetrics.hpp>

#include <Configuration/WorkerConfiguration.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <OptimizerTestUtils.hpp>
#include <QueryOptimizerConfiguration.hpp>

#include <BaseUnitTest.hpp>

namespace NES
{
namespace
{

PlacementInput smallInput()
{
    OperatorGraph graph;
    graph.addOperator(OperatorId{1});
    graph.addOperator(OperatorId{2});
    graph.addOperator(OperatorId{3});
    graph.addEdge(PlacementEdge{.producer = OperatorId{1}, .consumer = OperatorId{2}});
    graph.addEdge(PlacementEdge{.producer = OperatorId{2}, .consumer = OperatorId{3}});

    NodeTopology topology;
    topology.addNode(
        PlacementNode{
            .host = Host("stable-a:8080"),
            .kind = NodeKind::STABLE,
            .computeCapacity = ComputeCapacity{10},
            .memoryCapacity = MemoryCapacity{1024},
            .energyCoefficient = Coefficient{1.0},
            .maxOperators = CapacityKind::Unlimited{}});
    topology.addNode(
        PlacementNode{
            .host = Host("stable-b:8080"),
            .kind = NodeKind::STABLE,
            .computeCapacity = ComputeCapacity{10},
            .memoryCapacity = MemoryCapacity{1024},
            .energyCoefficient = Coefficient{1.0},
            .maxOperators = CapacityKind::Unlimited{}});
    topology.addNode(
        PlacementNode{
            .host = Host("temporary-a:8080"),
            .kind = NodeKind::TEMPORARY,
            .computeCapacity = ComputeCapacity{10},
            .memoryCapacity = MemoryCapacity{1024},
            .energyCoefficient = Coefficient{0.1},
            .maxOperators = CapacityKind::Unlimited{}});

    return PlacementInput{
        std::move(graph),
        std::move(topology),
        OperatorDemand{.compute = ComputeCapacity{1}, .memory = MemoryCapacity{0}},
        Weight{0.5},
        Weight{0.5},
        PaymentConfig{.alphaBar = Coefficient{1.0}, .bidStep = Coefficient{0.1}}};
}

}

class PlacementMetricsTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("PlacementMetricsTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("PlacementMetricsTest test class SetUpTestCase.");
    }

protected:
    void SetUp() override
    {
        BaseUnitTest::SetUp();
        spoolDirectory = std::filesystem::temp_directory_path()
            / ("nes-placement-metrics-" + std::to_string(::getpid()) + "-" + std::to_string(counter.fetch_add(1)));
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

    void startMetrics()
    {
        Metrics::MetricsConfig config;
        config.enabled = true;
        config.spoolDirectory = spoolDirectory;
        config.nodeId = "coordinator";
        config.nodeOrdinal = Metrics::MetricNodeId{0};
        config.drainInterval = std::chrono::milliseconds(5);
        Metrics::MetricsPipeline::instance().start(config);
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

TEST_F(PlacementMetricsTest, WritesPhaseRecordsWithInstanceSize)
{
    const auto input = smallInput();
    startMetrics();

    recordPlacementPhase(DistributedQueryId("q-1"), input, Metrics::PlacementRecord::Phase::BASELINE, Metrics::MetricDurationNs{1'234});
    recordPlacementPhase(
        DistributedQueryId("q-1"),
        input,
        Metrics::PlacementRecord::Phase::PAYMENT,
        Metrics::MetricDurationNs{5'678},
        Metrics::MetricBidCount{9});
    recordPlacementPhase(
        DistributedQueryId("q-1"),
        Metrics::PlacementRecord::Phase::TOTAL,
        Metrics::MetricDurationNs{9'000},
        Metrics::MetricOperatorCount{3},
        Metrics::MetricWorkerCount{3},
        Metrics::MetricWorkerCount{1});
    Metrics::MetricsPipeline::instance().stop();

    const auto lines = readLines(spoolDirectory / "coordinator" / "placement.jsonl");
    ASSERT_EQ(lines.size(), 3U);

    /// The instance size is derived from the placement input, so every phase record carries it.
    for (const auto& line : lines)
    {
        EXPECT_NE(line.find(R"("type":"placement")"), std::string::npos);
        EXPECT_NE(line.find(R"("queryId":"q-1")"), std::string::npos);
        EXPECT_NE(line.find(R"("opCount":3)"), std::string::npos);
        EXPECT_NE(line.find(R"("nodeCount":3)"), std::string::npos);
        EXPECT_NE(line.find(R"("tempNodeCount":1)"), std::string::npos);
    }

    EXPECT_NE(lines[0].find(R"("phase":"baseline")"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("durationNs":1234)"), std::string::npos);
    EXPECT_NE(lines[1].find(R"("phase":"payment")"), std::string::npos);
    EXPECT_NE(lines[1].find(R"("reruns":9)"), std::string::npos);
    /// The bid grid {0.1, ..., 1.0} has ten steps; only the phase records derived from the input know it.
    EXPECT_NE(lines[1].find(R"("gridSize":10)"), std::string::npos);
    EXPECT_NE(lines[2].find(R"("phase":"total")"), std::string::npos);
}

TEST_F(PlacementMetricsTest, WritesOnePaymentRecordPerClaimedOperator)
{
    const NodePayment payment{
        .worker = Host("temporary-a:8080"),
        .total = Payment{1.0},
        .unit = UnitReward{0.5},
        .allocatedCompute = ComputeCapacity{2},
        .alphaReported = Coefficient{0.1},
        .claimedOperators = {OperatorId{2}, OperatorId{3}},
        .paymentNs = Metrics::MetricDurationNs{2'000'000}};
    PaymentLedger ledger;
    ledger.record(payment);

    startMetrics();
    recordPayments(DistributedQueryId("q-1"), ledger, ComputeCapacity{1});
    Metrics::MetricsPipeline::instance().stop();

    const auto lines = readLines(spoolDirectory / "coordinator" / "payment.jsonl");
    ASSERT_EQ(lines.size(), 3U);

    /// One summary record for the worker, plus one record per claimed operator.
    EXPECT_NE(lines[0].find(R"("worker":"temporary-a:8080")"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("operatorId":)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("nodeTotal":1)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("alphaReported":0.1)"), std::string::npos);
    EXPECT_NE(lines[0].find(R"("paymentMs":2)"), std::string::npos);

    EXPECT_NE(lines[1].find(R"("operatorId":2)"), std::string::npos);
    EXPECT_NE(lines[1].find(R"("money":0.5)"), std::string::npos);
    EXPECT_NE(lines[2].find(R"("operatorId":3)"), std::string::npos);
    EXPECT_NE(lines[2].find(R"("money":0.5)"), std::string::npos);
}

TEST_F(PlacementMetricsTest, WritesNothingWhenThePipelineIsStopped)
{
    const auto input = smallInput();
    recordPlacementPhase(DistributedQueryId("q-1"), input, Metrics::PlacementRecord::Phase::BASELINE, Metrics::MetricDurationNs{1'234});
    recordPlacementPhase(
        DistributedQueryId("q-1"),
        Metrics::PlacementRecord::Phase::TOTAL,
        Metrics::MetricDurationNs{9'000},
        Metrics::MetricOperatorCount{3},
        Metrics::MetricWorkerCount{3},
        Metrics::MetricWorkerCount{1});

    EXPECT_FALSE(std::filesystem::exists(spoolDirectory / "coordinator" / "placement.jsonl"));
}

/// Regression guard: the plan traversal used to hold two temporaries of getRootOperators(), which crashed only when
/// metrics were enabled and an optimizer run happened.
TEST(PlacementOperatorCountTest, CountsTheDistinctOperatorsOfThePlan)
{
    OptimizerTestUtils utils;
    const auto schema = utils.createSchema({"value"});
    const auto source = utils.createSource("src", schema);
    const auto sink = utils.createSink(source, "sink", schema);
    const auto plan = utils.createPlan(sink);

    EXPECT_EQ(countLogicalOperators(plan).getRawValue(), 2U);
}

namespace
{

LiteralConfigValue literalValue(std::string name, ConfigLiteral value)
{
    return LiteralConfigValue{QualifiedIdentifier::parse(name), std::move(value)};
}

}

/// The worker and the coordinator read the pipeline settings from their own configuration sections.
TEST(ExperimentMetricsConfigurationTest, ParsesTheOptimizerSection)
{
    const Schema<LiteralConfigValue, Ordered> passed{
        literalValue("optimizer.experiment_metrics.enabled", ConfigLiteral{true}),
        literalValue("optimizer.experiment_metrics.spool_directory", ConfigLiteral{std::string{"/tmp/spool"}}),
        literalValue("optimizer.experiment_metrics.node_id", ConfigLiteral{std::string{"coordinator-1"}}),
        literalValue("optimizer.experiment_metrics.node_ordinal", ConfigLiteral{int64_t{7}}),
        literalValue("optimizer.experiment_metrics.drain_interval_ms", ConfigLiteral{int64_t{25}})};

    const auto configuration = resolveConfiguration<QueryOptimizerConfiguration>(passed);
    ASSERT_TRUE(configuration.has_value());
    EXPECT_TRUE(configuration->experimentMetrics.enabled);
    EXPECT_EQ(configuration->experimentMetrics.spoolDirectory, "/tmp/spool");
    EXPECT_EQ(configuration->experimentMetrics.nodeId, "coordinator-1");
    EXPECT_EQ(configuration->experimentMetrics.nodeOrdinal, 7U);
    EXPECT_EQ(configuration->experimentMetrics.drainIntervalMs, 25U);
}

TEST(ExperimentMetricsConfigurationTest, ParsesTheWorkerSection)
{
    const Schema<LiteralConfigValue, Ordered> passed{
        literalValue("worker.experiment_metrics.enabled", ConfigLiteral{true}),
        literalValue("worker.experiment_metrics.node_ordinal", ConfigLiteral{int64_t{2}})};

    const auto configuration = resolveConfiguration<WorkerConfiguration>(passed);
    ASSERT_TRUE(configuration.has_value());
    EXPECT_TRUE(configuration->experimentMetrics.enabled);
    EXPECT_EQ(configuration->experimentMetrics.nodeOrdinal, 2U);
}

/// A configuration that predates the section must keep resolving, with the pipeline disabled.
TEST(ExperimentMetricsConfigurationTest, DefaultsToDisabled)
{
    const auto optimizer = resolveConfiguration<QueryOptimizerConfiguration>(Schema<LiteralConfigValue, Ordered>{});
    ASSERT_TRUE(optimizer.has_value());
    EXPECT_FALSE(optimizer->experimentMetrics.enabled);

    const auto worker = resolveConfiguration<WorkerConfiguration>(Schema<LiteralConfigValue, Ordered>{});
    ASSERT_TRUE(worker.has_value());
    EXPECT_FALSE(worker->experimentMetrics.enabled);
}

}
