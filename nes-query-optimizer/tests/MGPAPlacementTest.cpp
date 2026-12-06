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
    PaymentConfig payment = {})
{
    return PlacementInput{std::move(graph), std::move(topology), OperatorDemand{.compute = compute, .memory = memory}, beta, payment};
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

/// With beta = 1 the only objective is locality. The projection is placed on the sink's worker because the source's
/// worker reaches it only over a slower link.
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

    const auto placement
        = placeOnly(makeInput(std::move(graph), std::move(topology), ComputeCapacity{1}, MemoryCapacity{1}));

    ASSERT_TRUE(placement.nodeOf(projectionId).has_value());
    ASSERT_TRUE(placement.nodeOf(secondProjectionId).has_value());
    /// Each stable node can hold one projection, so the two projections must end up on different nodes.
    EXPECT_NE(*placement.nodeOf(projectionId), *placement.nodeOf(secondProjectionId));
    EXPECT_EQ(operatorsOn(placement, stableA), 2U);  /// source + one projection
    EXPECT_EQ(operatorsOn(placement, stableC), 2U);  /// sink + one projection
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
    EXPECT_NEAR(payment.total.getRawValue(), 0.9, 1e-9);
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

/// The temporary worker has no link back to the sink's worker, so the projection is not eligible.
TEST_F(MGPAPlacementTest, MGPA_RequiresDirectLinks)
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

/// One claimed operator: X = 1, alphaHat = 0.1. The default grid is 0.2 .. 1.0 in steps of 0.1; the bid 1.0 loses
/// the operator (delta is zero), so eight bids keep it. t = 0.1 * 1 + 8 * 0.1 * 1 = 0.9 and r = 0.9.
TEST_F(MGPAPlacementTest, PaymentForOneClaimedOperator)
{
    const auto result = placeMGPA(makeInput(chain(stableA, stableC), threeNodeTopology()));

    ASSERT_EQ(result.payments.size(), 1U);
    const auto& payment = result.payments.payments().front();
    EXPECT_EQ(payment.worker, temporaryB);
    EXPECT_EQ(payment.allocatedCompute, ComputeCapacity{1});
    EXPECT_NEAR(payment.total.getRawValue(), 0.9, 1e-9);
    EXPECT_NEAR(payment.unit.getRawValue(), 0.9, 1e-9);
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

/// Two claimed operators: X = 2, so t and r scale linearly with the allocation; r stays 0.9.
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
    EXPECT_NEAR(payment.total.getRawValue(), 1.8, 1e-9);
    EXPECT_NEAR(payment.unit.getRawValue(), 0.9, 1e-9);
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
