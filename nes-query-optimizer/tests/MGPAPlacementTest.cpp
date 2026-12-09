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

#include <Placement/MGPAPlacement.hpp>

#include <cstddef>
#include <utility>

#include <Identifiers/Identifiers.hpp>
#include <Placement/PlacementInput.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <WorkerConfig.hpp>

namespace NES
{
namespace
{
const Host stableA("stable-a");
const Host temporaryB("temporary-b");
const Host stableC("stable-c");
const Host stableD("stable-d");
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization) test-only constant
const Host stableX("stable-x");
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization) test-only constant
const Host stableY("stable-y");
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization) test-only constant
const Host stableZ("stable-z");

const OperatorId sourceId{1};
const OperatorId projectionId{2};
const OperatorId sinkId{3};
const OperatorId secondProjectionId{4};

PlacementNode stableNode(
    const Host& host,
    Coefficient cost,
    ComputeCapacity compute = ComputeCapacity{10},
    MemoryCapacity memory = MemoryCapacity{1024},
    Capacity maxOperators = CapacityKind::Unlimited{})
{
    return PlacementNode{
        .host = host,
        .kind = NodeKind::STABLE,
        .computeCapacity = compute,
        .memoryCapacity = memory,
        .energyCoefficient = cost,
        .maxOperators = maxOperators};
}

PlacementNode temporaryNode(
    const Host& host,
    Coefficient cost,
    ComputeCapacity compute = ComputeCapacity{10},
    MemoryCapacity memory = MemoryCapacity{1024},
    Capacity maxOperators = CapacityKind::Unlimited{})
{
    return PlacementNode{
        .host = host,
        .kind = NodeKind::TEMPORARY,
        .computeCapacity = compute,
        .memoryCapacity = memory,
        .energyCoefficient = cost,
        .maxOperators = maxOperators};
}

void link(NodeTopology& topology, const Host& from, const Host& to, Bandwidth bandwidth)
{
    topology.addLink(PlacementLink{.from = from, .to = to, .bandwidth = bandwidth});
}

OperatorGraph chain(const Host& sourceHost, const Host& sinkHost)
{
    OperatorGraph graph;
    graph.addOperator(sourceId);
    graph.addOperator(projectionId);
    graph.addOperator(sinkId);
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    graph.addEdge(PlacementEdge{.producer = projectionId, .consumer = sinkId});
    graph.pin(sourceId, sourceHost);
    graph.pin(sinkId, sinkHost);
    return graph;
}

/// source -> projection -> secondProjection -> sink, used to put two connected operators on one stable worker.
OperatorGraph twoOperatorChain(const Host& sourceHost, const Host& sinkHost)
{
    OperatorGraph graph;
    graph.addOperator(sourceId);
    graph.addOperator(projectionId);
    graph.addOperator(secondProjectionId);
    graph.addOperator(sinkId);
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    graph.addEdge(PlacementEdge{.producer = projectionId, .consumer = secondProjectionId});
    graph.addEdge(PlacementEdge{.producer = secondProjectionId, .consumer = sinkId});
    graph.pin(sourceId, sourceHost);
    graph.pin(sinkId, sinkHost);
    return graph;
}

NodeTopology threeNodeTopology(Bandwidth stableToTemporary = Bandwidth{100}, Bandwidth temporaryToStable = Bandwidth{100})
{
    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{0.1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}));
    link(topology, stableA, temporaryB, stableToTemporary);
    link(topology, temporaryB, stableC, temporaryToStable);
    link(topology, stableA, stableC, Bandwidth{100});
    return topology;
}

PlacementInput makeInput(
    OperatorGraph graph,
    NodeTopology topology,
    ComputeCapacity compute = ComputeCapacity{1},
    MemoryCapacity memory = MemoryCapacity{0},
    Weight beta = Weight{0.5},
    PaymentConfig payment = {},
    Weight hopDecay = Weight{0.5})
{
    return PlacementInput{
        std::move(graph), std::move(topology), OperatorDemand{.compute = compute, .memory = memory}, beta, hopDecay, payment};
}

OperatorPlacement placeOnly(const PlacementInput& input)
{
    return placeMGPA(input).placement;
}

size_t operatorsOn(const OperatorPlacement& placement, const Host& host)
{
    size_t count = 0;
    for (const auto& [id, assignedHost] : placement)
    {
        if (assignedHost == host)
        {
            ++count;
        }
    }
    return count;
}
}

class MGPAPlacementTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("MGPAPlacementTest.log", LogLevel::LOG_DEBUG); }
};

/// With beta = 1 the only objective is locality. The projection is placed on the sink's worker because it is zero
/// hops away from its only consumer; the source's worker is one hop away and stable-d cannot reach the sink at all.
TEST_F(MGPAPlacementTest, BaselinePlacesProjectionOnSinkNode)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}));
    topology.addNode(stableNode(stableD, Coefficient{1.0}));
    link(topology, stableA, stableC, Bandwidth{50});
    link(topology, stableA, stableD, Bandwidth{100});

    const auto placement
        = placeOnly(makeInput(chain(stableA, stableC), std::move(topology), ComputeCapacity{1}, MemoryCapacity{0}, Weight{1.0}));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    EXPECT_EQ(*placement.nodeOf(projectionId), stableC);
}

/// The temporary worker is cheaper than both stable workers, and both of its links exist, so MGPA claims the
/// projection.
TEST_F(MGPAPlacementTest, MGPA_ClaimsCheaperTemporaryNode)
{
    const auto placement = placeOnly(makeInput(chain(stableA, stableC), threeNodeTopology()));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    EXPECT_EQ(*placement.nodeOf(projectionId), temporaryB);
}

/// The coordinator records the placement cost per phase (C1/C2), so the algorithm has to report the phases it ran.
TEST_F(MGPAPlacementTest, ReportsPhaseTimingsToTheObserver)
{
    class RecordingObserver final : public PlacementPhaseObserver
    {
    public:
        void onPhase(
            const PlacementInput&,
            const Metrics::PlacementRecord::Phase reportedPhase,
            const Metrics::MetricDurationNs durationNs,
            const Metrics::MetricBidCount rerunCount) override
        {
            phases.push_back(reportedPhase);
            durationsNs.push_back(durationNs);
            rerunsPerPhase.push_back(rerunCount);
        }

        std::vector<Metrics::PlacementRecord::Phase> phases;
        std::vector<Metrics::MetricDurationNs> durationsNs;
        std::vector<Metrics::MetricBidCount> rerunsPerPhase;
    };

    RecordingObserver observer;
    const auto input = makeInput(chain(stableA, stableC), threeNodeTopology());
    const auto result = placeMGPA(input, &observer);

    ASSERT_EQ(observer.phases.size(), 3U);
    EXPECT_EQ(observer.phases[0], Metrics::PlacementRecord::Phase::BASELINE);
    EXPECT_EQ(observer.phases[1], Metrics::PlacementRecord::Phase::KNAPSACK);
    EXPECT_EQ(observer.phases[2], Metrics::PlacementRecord::Phase::PAYMENT);

    /// Only the payment phase reruns the allocation, once per bid above the reported coefficient.
    EXPECT_EQ(observer.rerunsPerPhase[0].getRawValue(), 0U);
    EXPECT_EQ(observer.rerunsPerPhase[1].getRawValue(), 0U);
    EXPECT_EQ(observer.rerunsPerPhase[2].getRawValue(), 9U);

    EXPECT_EQ(result.placement.size(), 3U);
}

/// The payment is only useful if the coordinator knows what it was paid for: the reported bid and the claimed
/// operators (their share of the payment is unit * F_o).
TEST_F(MGPAPlacementTest, PaymentRemembersClaimedOperatorsAndBid)
{
    const auto result = placeMGPA(makeInput(chain(stableA, stableC), threeNodeTopology()));

    ASSERT_EQ(result.payments.size(), 1U);
    const auto& payment = result.payments.payments().front();
    EXPECT_EQ(payment.worker, temporaryB);
    EXPECT_DOUBLE_EQ(payment.alphaReported.getRawValue(), 0.1);
    ASSERT_EQ(payment.claimedOperators.size(), 1U);
    EXPECT_EQ(payment.claimedOperators.front(), projectionId);
    EXPECT_EQ(payment.allocatedCompute.getRawValue(), 1U);
}

/// The result covers every operator exactly once.
TEST_F(MGPAPlacementTest, PlacementCoversEveryOperator)
{
    const auto placement = placeOnly(makeInput(chain(stableA, stableC), threeNodeTopology()));

    EXPECT_EQ(placement.size(), 3U);
    EXPECT_TRUE(placement.contains(sourceId));
    EXPECT_TRUE(placement.contains(projectionId));
    EXPECT_TRUE(placement.contains(sinkId));
}

/// Sources and sinks are pinned even when the temporary worker is free.
TEST_F(MGPAPlacementTest, MGPA_KeepsSourcesAndSinksPinned)
{
    auto topology = threeNodeTopology();
    const auto placement = placeOnly(makeInput(chain(stableA, stableC), std::move(topology)));

    ASSERT_TRUE(placement.nodeOf(sourceId).has_value());
    EXPECT_EQ(*placement.nodeOf(sourceId), stableA);
    ASSERT_TRUE(placement.nodeOf(sinkId).has_value());
    EXPECT_EQ(*placement.nodeOf(sinkId), stableC);
}

/// A temporary worker with maxOperators = 1 can claim only one of the two eligible projections.
TEST_F(MGPAPlacementTest, MGPA_RespectsOperatorCountCapacity)
{
    OperatorGraph graph;
    graph.addOperator(sourceId);
    graph.addOperator(projectionId);
    graph.addOperator(secondProjectionId);
    graph.addOperator(sinkId);
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    graph.addEdge(PlacementEdge{.producer = projectionId, .consumer = sinkId});
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = secondProjectionId});
    graph.addEdge(PlacementEdge{.producer = secondProjectionId, .consumer = sinkId});
    graph.pin(sourceId, stableA);
    graph.pin(sinkId, stableC);

    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{0.1}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}));
    link(topology, stableA, temporaryB, Bandwidth{100});
    link(topology, temporaryB, stableC, Bandwidth{100});
    link(topology, stableA, stableC, Bandwidth{100});

    const auto placement = placeOnly(makeInput(std::move(graph), std::move(topology)));

    EXPECT_EQ(operatorsOn(placement, temporaryB), 1U);
}

/// A temporary worker with compute capacity 1 and operator demand 1 can claim only one operator.
TEST_F(MGPAPlacementTest, MGPA_RespectsComputeCapacity)
{
    OperatorGraph graph;
    graph.addOperator(sourceId);
    graph.addOperator(projectionId);
    graph.addOperator(secondProjectionId);
    graph.addOperator(sinkId);
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    graph.addEdge(PlacementEdge{.producer = projectionId, .consumer = sinkId});
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = secondProjectionId});
    graph.addEdge(PlacementEdge{.producer = secondProjectionId, .consumer = sinkId});
    graph.pin(sourceId, stableA);
    graph.pin(sinkId, stableC);

    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{0.1}, ComputeCapacity{1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}));
    link(topology, stableA, temporaryB, Bandwidth{100});
    link(topology, temporaryB, stableC, Bandwidth{100});
    link(topology, stableA, stableC, Bandwidth{100});

    const auto placement = placeOnly(makeInput(std::move(graph), std::move(topology), ComputeCapacity{1}, MemoryCapacity{0}));

    EXPECT_EQ(operatorsOn(placement, temporaryB), 1U);
}

/// A temporary worker with 1 byte of memory and operator demand 1 can claim only one operator.
TEST_F(MGPAPlacementTest, MGPA_RespectsMemoryCapacity)
{
    OperatorGraph graph;
    graph.addOperator(sourceId);
    graph.addOperator(projectionId);
    graph.addOperator(secondProjectionId);
    graph.addOperator(sinkId);
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    graph.addEdge(PlacementEdge{.producer = projectionId, .consumer = sinkId});
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = secondProjectionId});
    graph.addEdge(PlacementEdge{.producer = secondProjectionId, .consumer = sinkId});
    graph.pin(sourceId, stableA);
    graph.pin(sinkId, stableC);

    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{0.1}, ComputeCapacity{10}, MemoryCapacity{1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}));
    link(topology, stableA, temporaryB, Bandwidth{100});
    link(topology, temporaryB, stableC, Bandwidth{100});
    link(topology, stableA, stableC, Bandwidth{100});

    const auto placement = placeOnly(makeInput(std::move(graph), std::move(topology), ComputeCapacity{1}, MemoryCapacity{1}));

    EXPECT_EQ(operatorsOn(placement, temporaryB), 1U);
}

/// Memory is a real dimension of the baseline: with room for one operator per stable node, the two projections must
/// split across the two nodes instead of both going to the better-scoring one.
TEST_F(MGPAPlacementTest, BaselineRespectsMemoryCapacity)
{
    OperatorGraph graph;
    graph.addOperator(sourceId);
    graph.addOperator(projectionId);
    graph.addOperator(secondProjectionId);
    graph.addOperator(sinkId);
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    graph.addEdge(PlacementEdge{.producer = projectionId, .consumer = sinkId});
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = secondProjectionId});
    graph.addEdge(PlacementEdge{.producer = secondProjectionId, .consumer = sinkId});
    graph.pin(sourceId, stableA);
    graph.pin(sinkId, stableC);

    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1}));
    link(topology, stableA, stableC, Bandwidth{100});

    const auto placement = placeOnly(makeInput(std::move(graph), std::move(topology), ComputeCapacity{1}, MemoryCapacity{1}));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    ASSERT_TRUE(placement.nodeOf(secondProjectionId).has_value());
    /// Each stable node can hold one projection, so the two projections must end up on different nodes.
    EXPECT_NE(*placement.nodeOf(projectionId), *placement.nodeOf(secondProjectionId));
    EXPECT_EQ(operatorsOn(placement, stableA), 2U); /// source + one projection
    EXPECT_EQ(operatorsOn(placement, stableC), 2U); /// sink + one projection
}

/// Baseline fails when memory is the binding constraint: compute and operator count would allow both projections on
/// one node, memory only allows one.
TEST_F(MGPAPlacementTest, BaselineFailsWhenMemoryCannotHoldAllOperators)
{
    OperatorGraph graph;
    graph.addOperator(sourceId);
    graph.addOperator(projectionId);
    graph.addOperator(secondProjectionId);
    graph.addOperator(sinkId);
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    graph.addEdge(PlacementEdge{.producer = projectionId, .consumer = sinkId});
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = secondProjectionId});
    graph.addEdge(PlacementEdge{.producer = secondProjectionId, .consumer = sinkId});
    graph.pin(sourceId, stableA);
    graph.pin(sinkId, stableA);

    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1}));

    try
    {
        static_cast<void>(placeOnly(makeInput(std::move(graph), std::move(topology), ComputeCapacity{1}, MemoryCapacity{1})));
        FAIL() << "expected a placement failure";
    }
    catch (const Exception& exception)
    {
        EXPECT_EQ(exception.code(), ErrorCode::PlacementFailure);
    }
}

/// Compute alone would let the temporary worker claim both projections; its memory only holds one. The claim and the
/// critical-value payment must both use X(alphaHat) = 1.
TEST_F(MGPAPlacementTest, MGPA_MemoryCapacityLimitsClaimAndPayment)
{
    OperatorGraph graph;
    graph.addOperator(sourceId);
    graph.addOperator(projectionId);
    graph.addOperator(secondProjectionId);
    graph.addOperator(sinkId);
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    graph.addEdge(PlacementEdge{.producer = projectionId, .consumer = sinkId});
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = secondProjectionId});
    graph.addEdge(PlacementEdge{.producer = secondProjectionId, .consumer = sinkId});
    graph.pin(sourceId, stableA);
    graph.pin(sinkId, stableC);

    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{0.1}, ComputeCapacity{10}, MemoryCapacity{1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}));
    link(topology, stableA, temporaryB, Bandwidth{100});
    link(topology, temporaryB, stableC, Bandwidth{100});
    link(topology, stableA, stableC, Bandwidth{100});

    const auto result = placeMGPA(makeInput(std::move(graph), std::move(topology), ComputeCapacity{1}, MemoryCapacity{1}));

    EXPECT_EQ(operatorsOn(result.placement, temporaryB), 1U);
    ASSERT_EQ(result.payments.size(), 1U);
    const auto& payment = result.payments.payments().front();
    EXPECT_EQ(payment.allocatedCompute, ComputeCapacity{1});
    EXPECT_NEAR(payment.total.getRawValue(), 0.7, 1e-9);
}

/// The temporary worker is more expensive, so the negative delta keeps the projection on a stable worker.
TEST_F(MGPAPlacementTest, MGPA_DoesNotMoveToMoreExpensiveTemporaryNode)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{0.1}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{10.0}));
    topology.addNode(stableNode(stableC, Coefficient{0.1}));
    link(topology, stableA, temporaryB, Bandwidth{100});
    link(topology, temporaryB, stableC, Bandwidth{100});
    link(topology, stableA, stableC, Bandwidth{100});

    const auto placement = placeOnly(makeInput(chain(stableA, stableC), std::move(topology)));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    EXPECT_NE(*placement.nodeOf(projectionId), temporaryB);
}

/// The baseline itself must respect the stable workers' operator-count capacity.
TEST_F(MGPAPlacementTest, BaselineRespectsStableCapacity)
{
    OperatorGraph graph;
    graph.addOperator(sourceId);
    graph.addOperator(projectionId);
    graph.addOperator(secondProjectionId);
    graph.addOperator(sinkId);
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    graph.addEdge(PlacementEdge{.producer = projectionId, .consumer = sinkId});
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = secondProjectionId});
    graph.addEdge(PlacementEdge{.producer = secondProjectionId, .consumer = sinkId});
    graph.pin(sourceId, stableA);
    graph.pin(sinkId, stableC);

    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{1}));
    link(topology, stableA, stableC, Bandwidth{100});

    const auto placement = placeOnly(makeInput(std::move(graph), std::move(topology)));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    ASSERT_TRUE(placement.nodeOf(secondProjectionId).has_value());
    EXPECT_NE(*placement.nodeOf(projectionId), *placement.nodeOf(secondProjectionId));
}

/// The temporary worker has no path back to the sink's worker, so the projection is not eligible. Reachability is
/// transitive (L+), but a missing directed path is still a hard failure.
TEST_F(MGPAPlacementTest, MGPARequiresReachability)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{0.0}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}));
    link(topology, stableA, temporaryB, Bandwidth{100});
    link(topology, stableA, stableC, Bandwidth{100});

    const auto placement = placeOnly(makeInput(chain(stableA, stableC), std::move(topology)));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    EXPECT_NE(*placement.nodeOf(projectionId), temporaryB);
}

/// The only stable placement for the projection is the source's worker, and it reaches the sink only through
/// stable-x (two hops). The baseline must accept L+ instead of requiring a direct link.
TEST_F(MGPAPlacementTest, BaselineAllowsMultiHopReachability)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(stableNode(stableX, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    link(topology, stableA, stableX, Bandwidth{100});
    link(topology, stableX, stableC, Bandwidth{100});

    const auto placement
        = placeOnly(makeInput(chain(stableA, stableC), std::move(topology), ComputeCapacity{1}, MemoryCapacity{0}, Weight{1.0}));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    EXPECT_EQ(*placement.nodeOf(projectionId), stableA);
}

/// Two reachable stable workers compete for the projection: stable-x is one hop from the sink, stable-y is two hops
/// away. With gamma < 1 the shorter path wins.
TEST_F(MGPAPlacementTest, BaselinePrefersFewerHops)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    topology.addNode(stableNode(stableX, Coefficient{1.0}));
    topology.addNode(stableNode(stableY, Coefficient{1.0}));
    topology.addNode(stableNode(stableZ, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    link(topology, stableA, stableX, Bandwidth{100});
    link(topology, stableX, stableC, Bandwidth{100});
    link(topology, stableA, stableY, Bandwidth{100});
    link(topology, stableY, stableZ, Bandwidth{100});
    link(topology, stableZ, stableC, Bandwidth{100});

    const auto placement
        = placeOnly(makeInput(chain(stableA, stableC), std::move(topology), ComputeCapacity{1}, MemoryCapacity{0}, Weight{1.0}));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    EXPECT_EQ(*placement.nodeOf(projectionId), stableX);
}

/// With gamma = 1 the hop count no longer matters. Two reachable workers then tie and the host tie-break decides;
/// the farther worker has the smaller host name here, so it wins only in this flat-locality setting.
TEST_F(MGPAPlacementTest, GammaOneTreatsReachableWorkersEqually)
{
    const Host sourceHost("a-source");
    const Host sinkHost("z-sink");
    const Host farHost("a-far");
    const Host closeHost("z-close");
    const Host middleHost("m-middle");

    NodeTopology topology;
    topology.addNode(stableNode(sourceHost, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    topology.addNode(stableNode(farHost, Coefficient{1.0}));
    topology.addNode(stableNode(middleHost, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    topology.addNode(stableNode(closeHost, Coefficient{1.0}));
    topology.addNode(stableNode(sinkHost, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    link(topology, sourceHost, farHost, Bandwidth{100});
    link(topology, farHost, middleHost, Bandwidth{100});
    link(topology, middleHost, sinkHost, Bandwidth{100});
    link(topology, sourceHost, closeHost, Bandwidth{100});
    link(topology, closeHost, sinkHost, Bandwidth{100});

    const auto placement = placeOnly(
        makeInput(chain(sourceHost, sinkHost), std::move(topology), ComputeCapacity{1}, MemoryCapacity{0}, Weight{1.0}, {}, Weight{1.0}));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    EXPECT_EQ(*placement.nodeOf(projectionId), farHost);
}

/// The temporary worker is only reachable from the source through stable-x (two hops), but it reaches the sink
/// directly. With L+ it is eligible and the cheap cost makes the move worthwhile.
TEST_F(MGPAPlacementTest, MGPAClaimsTemporaryNodeReachableThroughMultiHop)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(stableNode(stableX, Coefficient{1.0}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{0.1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}));
    link(topology, stableA, stableX, Bandwidth{100});
    link(topology, stableX, temporaryB, Bandwidth{100});
    link(topology, temporaryB, stableC, Bandwidth{100});

    const auto placement = placeOnly(makeInput(chain(stableA, stableC), std::move(topology)));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    EXPECT_EQ(*placement.nodeOf(projectionId), temporaryB);
}

/// The baseline puts both connected operators on stable-a. The temporary worker is a topological twin of stable-a
/// (same upstream stable-x, same downstream stable-c), so it may claim the whole P^{-1}(stable-a) bundle atomically.
TEST_F(MGPAPlacementTest, MGPAMovesTopologicallyEquivalentStableNodeAsWhole)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableX, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{0.1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    link(topology, stableX, stableA, Bandwidth{100});
    link(topology, stableA, stableC, Bandwidth{100});
    link(topology, stableX, temporaryB, Bandwidth{100});
    link(topology, temporaryB, stableC, Bandwidth{100});

    const auto result
        = placeMGPA(makeInput(twoOperatorChain(stableX, stableC), std::move(topology), ComputeCapacity{1}, MemoryCapacity{0}, Weight{0.1}));

    ASSERT_TRUE(result.placement.nodeOf(projectionId).has_value());
    ASSERT_TRUE(result.placement.nodeOf(secondProjectionId).has_value());
    EXPECT_EQ(*result.placement.nodeOf(projectionId), temporaryB);
    EXPECT_EQ(*result.placement.nodeOf(secondProjectionId), temporaryB);
    EXPECT_EQ(operatorsOn(result.placement, stableA), 0U);
}

/// The bundle is atomic: with room for only one operator the whole two-operator preimage is rejected instead of
/// moving one operator and leaving its neighbour behind on stable-a.
TEST_F(MGPAPlacementTest, MGPADoesNotPartiallyMoveAtomicBundle)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableX, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{0.1}, ComputeCapacity{1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    link(topology, stableX, stableA, Bandwidth{100});
    link(topology, stableA, stableC, Bandwidth{100});
    link(topology, stableX, temporaryB, Bandwidth{100});
    link(topology, temporaryB, stableC, Bandwidth{100});

    const auto result
        = placeMGPA(makeInput(twoOperatorChain(stableX, stableC), std::move(topology), ComputeCapacity{1}, MemoryCapacity{0}, Weight{0.1}));

    ASSERT_TRUE(result.placement.nodeOf(projectionId).has_value());
    ASSERT_TRUE(result.placement.nodeOf(secondProjectionId).has_value());
    EXPECT_EQ(*result.placement.nodeOf(projectionId), stableA);
    EXPECT_EQ(*result.placement.nodeOf(secondProjectionId), stableA);
    EXPECT_EQ(operatorsOn(result.placement, temporaryB), 0U);
}

/// A bundle is paid like any other allocation: X is the sum of F_o over both operators, and the critical-value
/// integral reruns the same unit knapsack.
TEST_F(MGPAPlacementTest, PaymentForBundleUsesAllocatedOperators)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableX, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{0.1}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    link(topology, stableX, stableA, Bandwidth{100});
    link(topology, stableA, stableC, Bandwidth{100});
    link(topology, stableX, temporaryB, Bandwidth{100});
    link(topology, temporaryB, stableC, Bandwidth{100});

    const auto result
        = placeMGPA(makeInput(twoOperatorChain(stableX, stableC), std::move(topology), ComputeCapacity{1}, MemoryCapacity{0}, Weight{0.1}));

    ASSERT_EQ(result.payments.size(), 1U);
    const auto& payment = result.payments.payments().front();
    EXPECT_EQ(payment.worker, temporaryB);
    EXPECT_EQ(payment.allocatedCompute, ComputeCapacity{2});
    ASSERT_EQ(payment.claimedOperators.size(), 2U);
    EXPECT_NEAR(payment.total.getRawValue(), 1.8, 1e-9);
    EXPECT_NEAR(payment.unit.getRawValue(), 0.9, 1e-9);
}

/// beta = 1 only cares about locality, beta = 0 only cares about cost.
TEST_F(MGPAPlacementTest, BetaSwitchesBetweenLocalityAndCost)
{
    NodeTopology localityTopology;
    localityTopology.addNode(stableNode(stableA, Coefficient{0.1}, ComputeCapacity{10}));
    localityTopology.addNode(stableNode(stableC, Coefficient{10.0}, ComputeCapacity{10}));
    localityTopology.addNode(stableNode(stableD, Coefficient{1.0}, ComputeCapacity{10}));
    link(localityTopology, stableA, stableC, Bandwidth{50});
    link(localityTopology, stableA, stableD, Bandwidth{100});
    const auto localityPlacement
        = placeOnly(makeInput(chain(stableA, stableC), std::move(localityTopology), ComputeCapacity{1}, MemoryCapacity{0}, Weight{1.0}));
    ASSERT_TRUE(localityPlacement.nodeOf(projectionId).has_value());
    EXPECT_EQ(*localityPlacement.nodeOf(projectionId), stableC);

    NodeTopology costTopology;
    costTopology.addNode(stableNode(stableA, Coefficient{0.1}, ComputeCapacity{10}));
    costTopology.addNode(stableNode(stableC, Coefficient{10.0}, ComputeCapacity{10}));
    costTopology.addNode(stableNode(stableD, Coefficient{1.0}, ComputeCapacity{10}));
    link(costTopology, stableA, stableC, Bandwidth{50});
    link(costTopology, stableA, stableD, Bandwidth{100});
    const auto costPlacement
        = placeOnly(makeInput(chain(stableA, stableC), std::move(costTopology), ComputeCapacity{1}, MemoryCapacity{0}, Weight{0.0}));
    ASSERT_TRUE(costPlacement.nodeOf(projectionId).has_value());
    EXPECT_EQ(*costPlacement.nodeOf(projectionId), stableA);
}

/// The result is deterministic and independent of the order in which the graph was built.
TEST_F(MGPAPlacementTest, RepeatedRunsAndInsertionOrderDoNotChangeResult)
{
    const PlacementInput input = makeInput(chain(stableA, stableC), threeNodeTopology());
    const auto first = placeOnly(input);
    const auto second = placeOnly(input);
    EXPECT_EQ(*first.nodeOf(projectionId), *second.nodeOf(projectionId));
    EXPECT_EQ(*first.nodeOf(sourceId), *second.nodeOf(sourceId));
    EXPECT_EQ(*first.nodeOf(sinkId), *second.nodeOf(sinkId));

    OperatorGraph reverseGraph;
    reverseGraph.addOperator(sinkId);
    reverseGraph.addOperator(projectionId);
    reverseGraph.addOperator(sourceId);
    reverseGraph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    reverseGraph.addEdge(PlacementEdge{.producer = projectionId, .consumer = sinkId});
    reverseGraph.pin(sourceId, stableA);
    reverseGraph.pin(sinkId, stableC);
    const auto reversed = placeOnly(makeInput(std::move(reverseGraph), threeNodeTopology()));
    EXPECT_EQ(*first.nodeOf(projectionId), *reversed.nodeOf(projectionId));
}

/// One claimed operator: X = 1, alphaHat = 0.1, gamma = 0.5. The placement delta stays positive for bids below 0.75,
/// so the bids 0.2 .. 0.7 (six of them) keep the operator and the bids 0.8 .. 1.0 lose it.
/// t = 0.1 * 1 + 6 * 0.1 * 1 = 0.7 and r = 0.7.
TEST_F(MGPAPlacementTest, PaymentForOneClaimedOperator)
{
    const auto result = placeMGPA(makeInput(chain(stableA, stableC), threeNodeTopology()));

    ASSERT_EQ(result.payments.size(), 1U);
    const auto& payment = result.payments.payments().front();
    EXPECT_EQ(payment.worker, temporaryB);
    EXPECT_EQ(payment.allocatedCompute, ComputeCapacity{1});
    // W is normalized by L_max=|E| and C_max=sum F_o*max c_n, so this unit is 0.6 rather than
    // the unnormalized 0.7 of the old objective.
    EXPECT_NEAR(payment.total.getRawValue(), 0.6, 1e-9);
    EXPECT_NEAR(payment.unit.getRawValue(), 0.6, 1e-9);
}

/// If the temporary worker claims nothing, its payment is zero and the ledger still records it for transparency.
TEST_F(MGPAPlacementTest, PaymentIsZeroWhenNothingIsClaimed)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{0.1}));
    topology.addNode(temporaryNode(temporaryB, Coefficient{10.0}));
    topology.addNode(stableNode(stableC, Coefficient{0.1}));
    link(topology, stableA, temporaryB, Bandwidth{100});
    link(topology, temporaryB, stableC, Bandwidth{100});
    link(topology, stableA, stableC, Bandwidth{100});

    const auto result = placeMGPA(makeInput(chain(stableA, stableC), std::move(topology)));

    ASSERT_EQ(result.payments.size(), 1U);
    const auto& payment = result.payments.payments().front();
    EXPECT_EQ(payment.allocatedCompute, ComputeCapacity{0});
    EXPECT_NEAR(payment.total.getRawValue(), 0.0, 1e-9);
    EXPECT_NEAR(payment.unit.getRawValue(), 0.0, 1e-9);
}

/// Two claimed operators: X = 2, so t and r scale linearly with the allocation; r stays 0.7.
TEST_F(MGPAPlacementTest, PaymentScalesWithAllocation)
{
    OperatorGraph graph;
    graph.addOperator(sourceId);
    graph.addOperator(projectionId);
    graph.addOperator(secondProjectionId);
    graph.addOperator(sinkId);
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = projectionId});
    graph.addEdge(PlacementEdge{.producer = projectionId, .consumer = sinkId});
    graph.addEdge(PlacementEdge{.producer = sourceId, .consumer = secondProjectionId});
    graph.addEdge(PlacementEdge{.producer = secondProjectionId, .consumer = sinkId});
    graph.pin(sourceId, stableA);
    graph.pin(sinkId, stableC);

    const auto result = placeMGPA(makeInput(std::move(graph), threeNodeTopology()));

    ASSERT_EQ(result.payments.size(), 1U);
    const auto& payment = result.payments.payments().front();
    EXPECT_EQ(payment.allocatedCompute, ComputeCapacity{2});
    EXPECT_NEAR(payment.total.getRawValue(), 1.4, 1e-9);
    EXPECT_NEAR(payment.unit.getRawValue(), 0.7, 1e-9);
}

/// The bid grid is configurable: alphaBar = 0.5 and bidStep = 0.25 gives one bid above alphaHat = 0.1.
TEST_F(MGPAPlacementTest, PaymentGridIsConfigurable)
{
    const auto result = placeMGPA(makeInput(
        chain(stableA, stableC),
        threeNodeTopology(),
        ComputeCapacity{1},
        MemoryCapacity{0},
        Weight{0.5},
        PaymentConfig{.alphaBar = Coefficient{0.5}, .bidStep = Coefficient{0.25}}));

    ASSERT_EQ(result.payments.size(), 1U);
    const auto& payment = result.payments.payments().front();
    EXPECT_EQ(payment.allocatedCompute, ComputeCapacity{1});
    EXPECT_NEAR(payment.total.getRawValue(), 0.6, 1e-9);
    EXPECT_NEAR(payment.unit.getRawValue(), 0.6, 1e-9);
}

/// Stable workers are not paid; without a temporary worker the ledger is empty.
TEST_F(MGPAPlacementTest, NoPaymentsWithoutTemporaryWorkers)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}));
    link(topology, stableA, stableC, Bandwidth{100});

    const auto result = placeMGPA(makeInput(chain(stableA, stableC), std::move(topology)));

    EXPECT_TRUE(result.payments.empty());
}

/// Without any operator slot on the stable workers the baseline cannot place the projection.
TEST_F(MGPAPlacementTest, ThrowsWhenBaselineHasNoCapacity)
{
    NodeTopology topology;
    topology.addNode(stableNode(stableA, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    topology.addNode(stableNode(stableC, Coefficient{1.0}, ComputeCapacity{10}, MemoryCapacity{1024}, CapacityKind::Limited{0}));
    link(topology, stableA, stableC, Bandwidth{100});

    try
    {
        static_cast<void>(placeOnly(makeInput(chain(stableA, stableC), std::move(topology))));
        FAIL() << "expected a placement failure";
    }
    catch (const Exception& exception)
    {
        EXPECT_EQ(exception.code(), ErrorCode::PlacementFailure);
    }
}

}

namespace NES
{
/// Two pinned sources on different chargers feed one join. The join must go to a common downstream worker (edge or
/// cloud); placing it on one source's charger would make the other source's stream unreachable.
TEST_F(MGPAPlacementTest, JoinOfTwoPinnedSourcesOnDifferentWorkersUsesACommonDownstreamNode)
{
    const Host charger1("charger-1");
    const Host charger2("charger-2");
    const Host edge("edge-1");
    const Host cloud("cloud-1");

    NodeTopology topology;
    topology.addNode(stableNode(charger1, Coefficient{1.0}));
    topology.addNode(stableNode(charger2, Coefficient{1.0}));
    topology.addNode(stableNode(edge, Coefficient{1.0}));
    topology.addNode(stableNode(cloud, Coefficient{1.0}));
    link(topology, charger1, edge, Bandwidth{100});
    link(topology, charger2, edge, Bandwidth{100});
    link(topology, edge, cloud, Bandwidth{100});

    const OperatorId source1{101};
    const OperatorId source2{102};
    const OperatorId join{103};
    const OperatorId sink{104};
    OperatorGraph graph;
    for (const auto id : {source1, source2, join, sink})
    {
        graph.addOperator(id);
    }
    graph.addEdge(PlacementEdge{.producer = source1, .consumer = join});
    graph.addEdge(PlacementEdge{.producer = source2, .consumer = join});
    graph.addEdge(PlacementEdge{.producer = join, .consumer = sink});
    graph.pin(source1, charger1);
    graph.pin(source2, charger2);
    graph.pin(sink, cloud);

    const auto placement = placeOnly(makeInput(graph, std::move(topology), ComputeCapacity{1}, MemoryCapacity{0}, Weight{1.0}));
    EXPECT_EQ(placement.at(source1), charger1);
    EXPECT_EQ(placement.at(source2), charger2);
    EXPECT_EQ(placement.at(sink), cloud);
    EXPECT_TRUE(placement.at(join) == edge || placement.at(join) == cloud);
}
}
