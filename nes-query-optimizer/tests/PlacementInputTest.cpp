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

#include <Placement/PlacementInput.hpp>

#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Util/WorkerResources.hpp>
#include <gtest/gtest.h>
#include <WorkerConfig.hpp>

namespace NES
{
namespace
{

/// Constructed inside each test so the strongly typed Host values do not have static storage duration.
struct Hosts
{
    Host a{"stable-a"};
    Host b{"stable-b"};
    Host c{"stable-c"};
    Host d{"stable-d"};
    Host p{"stable-p"};
    Host q{"stable-q"};
    Host e{"stable-e"};
    Host f{"stable-f"};
    Host g{"stable-g"};
    Host h{"stable-h"};
};

PlacementNode stableNode(const Host& host)
{
    return PlacementNode{
        .host = host,
        .kind = NodeKind::STABLE,
        .computeCapacity = ComputeCapacity{10},
        .memoryCapacity = MemoryCapacity{1024},
        .energyCoefficient = Coefficient{1.0},
        .maxOperators = CapacityKind::Unlimited{}};
}

void addNode(NodeTopology& topology, const Host& host)
{
    topology.addNode(stableNode(host));
}

void addLink(NodeTopology& topology, const Host& from, const Host& target)
{
    topology.addLink(PlacementLink{.from = from, .to = target, .bandwidth = Bandwidth{100}});
}

NodeTopology buildTopology(const Hosts& hosts)
{
    NodeTopology topology;
    for (const auto& host : {hosts.a, hosts.b, hosts.c, hosts.d, hosts.p, hosts.q, hosts.e, hosts.f, hosts.g, hosts.h})
    {
        addNode(topology, host);
    }
    addLink(topology, hosts.a, hosts.b);
    addLink(topology, hosts.b, hosts.c);
    addLink(topology, hosts.a, hosts.c);
    addLink(topology, hosts.c, hosts.d);
    addLink(topology, hosts.p, hosts.e);
    addLink(topology, hosts.e, hosts.q);
    addLink(topology, hosts.p, hosts.f);
    addLink(topology, hosts.f, hosts.q);
    addLink(topology, hosts.p, hosts.g);
    addLink(topology, hosts.g, hosts.q);
    addLink(topology, hosts.g, hosts.d);
    return topology;
}

}

/// d(n, n) is zero, so a node always reaches itself even though the topology has no self edge.
TEST(PlacementInputTest, HopDistanceIsZeroForTheSameNode)
{
    const Hosts hosts;
    const auto topology = buildTopology(hosts);
    EXPECT_TRUE(topology.hasPath(hosts.a, hosts.a));
    const auto distance = topology.hopDistance(hosts.a, hosts.a);
    ASSERT_TRUE(distance.has_value());
    EXPECT_EQ(distance.value(), 0U);
}

/// A -> B -> C -> D is three hops, but A -> C -> D is two; the paper's d is the shortest path.
TEST(PlacementInputTest, HopDistanceUsesTheShortestDirectedPath)
{
    const Hosts hosts;
    const auto topology = buildTopology(hosts);
    const auto toC = topology.hopDistance(hosts.a, hosts.c);
    ASSERT_TRUE(toC.has_value());
    EXPECT_EQ(toC.value(), 1U);
    const auto toD = topology.hopDistance(hosts.a, hosts.d);
    ASSERT_TRUE(toD.has_value());
    EXPECT_EQ(toD.value(), 2U);
    const auto fromB = topology.hopDistance(hosts.b, hosts.d);
    ASSERT_TRUE(fromB.has_value());
    EXPECT_EQ(fromB.value(), 2U);
}

/// Reachability is directed: there is a path from A to D, but none from D back to A.
TEST(PlacementInputTest, UnreachableNodesHaveNoPath)
{
    const Hosts hosts;
    const auto topology = buildTopology(hosts);
    EXPECT_TRUE(topology.hasPath(hosts.a, hosts.d));
    EXPECT_FALSE(topology.hasPath(hosts.d, hosts.a));
    EXPECT_FALSE(topology.hopDistance(hosts.d, hosts.a).has_value());
}

/// A host that is not part of the topology is never reachable, even if it equals the source.
TEST(PlacementInputTest, UnknownNodeIsNotReachable)
{
    const Hosts hosts;
    const auto topology = buildTopology(hosts);
    const Host unknown("unknown");
    EXPECT_FALSE(topology.hasPath(hosts.a, unknown));
    EXPECT_FALSE(topology.hasPath(unknown, hosts.a));
    EXPECT_FALSE(topology.topologicallyEquivalent(hosts.a, unknown));
}

/// A link through a host that is not a topology node is not a usable forwarding path.
TEST(PlacementInputTest, UnknownIntermediateNodeDoesNotCreateAPath)
{
    const Hosts hosts;
    NodeTopology topology;
    addNode(topology, hosts.a);
    addNode(topology, hosts.c);
    const Host unknown("unknown");
    addLink(topology, hosts.a, unknown);
    addLink(topology, unknown, hosts.c);
    EXPECT_FALSE(topology.hasPath(hosts.a, hosts.c));
}

/// Topological equivalence means both the incoming and the outgoing neighbour set match.
TEST(PlacementInputTest, TopologicallyEquivalentNodesShareBothNeighbourSets)
{
    const Hosts hosts;
    const auto topology = buildTopology(hosts);
    EXPECT_TRUE(topology.topologicallyEquivalent(hosts.e, hosts.f));
    EXPECT_TRUE(topology.topologicallyEquivalent(hosts.e, hosts.e));
    EXPECT_EQ(topology.upstreamOf(hosts.e), std::vector<Host>{hosts.p});
    EXPECT_EQ(topology.downstreamOf(hosts.e), std::vector<Host>{hosts.q});
}

/// stable-g reaches hostQ like stable-e, but it also reaches hostD, so it is not a topological twin.
TEST(PlacementInputTest, DifferentNeighbourSetsAreNotEquivalent)
{
    const Hosts hosts;
    const auto topology = buildTopology(hosts);
    EXPECT_FALSE(topology.topologicallyEquivalent(hosts.e, hosts.g));
    EXPECT_FALSE(topology.topologicallyEquivalent(hosts.e, hosts.p));
    EXPECT_FALSE(topology.topologicallyEquivalent(hosts.e, hosts.h));
}

}
