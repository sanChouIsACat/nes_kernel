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

#include <compare>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <unordered_map>
#include <utility>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Metrics/MetricsRecord.hpp>
#include <Util/WorkerResources.hpp>
#include <WorkerConfig.hpp>

namespace NES
{

/// A directed data-flow edge: the producer's output feeds the consumer.
struct PlacementEdge
{
    OperatorId producer;
    OperatorId consumer;
};

/// A directed topology link and its bandwidth.
struct PlacementLink
{
    Host from;
    Host to;
    Bandwidth bandwidth;
};

/// The resources one worker offers to the placement.
struct PlacementNode
{
    Host host;
    NodeKind kind;
    ComputeCapacity computeCapacity;
    MemoryCapacity memoryCapacity;
    Coefficient energyCoefficient;
    Capacity maxOperators;
};

/// The uniform compute and memory demand of one operator.
struct OperatorDemand
{
    ComputeCapacity compute;
    MemoryCapacity memory;
};

class PlacementInput;

/// Receives the wall-clock cost of a placement phase. `placeMGPA` calls it once per phase when one is supplied, so a
/// caller can time the algorithm without the algorithm knowing anything about the metrics pipeline.
struct PlacementPhaseObserver
{
    virtual ~PlacementPhaseObserver() = default;

    /// `durationNs` is the time the phase took; `reruns` is the number of allocation reruns of the payment phase and
    /// is zero for every other phase.
    virtual void onPhase(
        const PlacementInput& input,
        Metrics::PlacementRecord::Phase phase,
        Metrics::MetricDurationNs durationNs,
        Metrics::MetricBidCount reruns) = 0;
};

/// Critical-value payment configuration: the bid grid is {0, bidStep, ..., alphaBar}. Values above a worker's
/// reported energy coefficient are used to reconstruct X_i(s) for the payment integral.
struct PaymentConfig
{
    Coefficient alphaBar{1.0};
    Coefficient bidStep{0.1};
};

/// The payment of one temporary worker after placement.
struct NodePayment
{
    Host worker;
    Payment total;
    UnitReward unit;
    ComputeCapacity allocatedCompute;
    /// The bid the worker reported, i.e. the coefficient the payment is based on.
    Coefficient alphaReported{0.0};
    /// The operators this worker claimed, in placement order. The per-operator share of `total` is `unit * F_o`.
    std::vector<OperatorId> claimedOperators{};
    /// Time the critical-value integral took for this worker.
    Metrics::MetricDurationNs paymentNs{Metrics::MetricDurationNs{0}};
};

/// The per-temporary-worker payments produced by one placement run.
class PaymentLedger
{
public:
    void record(NodePayment payment);

    [[nodiscard]] std::span<const NodePayment> payments() const;
    [[nodiscard]] bool empty() const;
    [[nodiscard]] size_t size() const;

private:
    std::vector<NodePayment> paymentList;
};

/// The logical DAG the algorithm places. Edges and pins are exposed through views, not through raw containers.
///
/// Direction follows data flow: an edge (producer, consumer) means the producer's output feeds the consumer.
/// `producersOf(id)` are therefore the operator's inputs (its children in a NES logical plan) and `consumersOf(id)`
/// are its downstream operators. The insertion order of addOperator() is irrelevant; the algorithm derives its own
/// reverse topological order from the edges.
class OperatorGraph
{
public:
    /// Adds an operator node. Idempotent, so an adapter may add a node before or after its edges.
    void addOperator(OperatorId id);

    /// Adds a data-flow edge. Both endpoints must be added separately with addOperator().
    void addEdge(const PlacementEdge& edge);

    /// Pins a source or sink to the worker it was declared on. Pinned operators are never moved and never consume
    /// capacity.
    void pin(OperatorId id, Host host);

    /// All operators, in insertion order. Use reverseTopologicalOrder semantics from the algorithm rather than relying
    /// on this order for placement decisions.
    [[nodiscard]] std::span<const OperatorId> operators() const;
    /// Downstream operators of `id` (the paper's N+). Empty for a sink.
    [[nodiscard]] std::span<const OperatorId> consumersOf(OperatorId id) const;
    /// Upstream operators of `id` (the paper's N-). Empty for a source.
    [[nodiscard]] std::span<const OperatorId> producersOf(OperatorId id) const;
    [[nodiscard]] bool contains(OperatorId id) const;
    [[nodiscard]] bool isPinned(OperatorId id) const;
    [[nodiscard]] std::optional<Host> pinnedHostOf(OperatorId id) const;

private:
    std::vector<OperatorId> operatorIds;
    std::unordered_map<OperatorId, std::vector<OperatorId>> consumers;
    std::unordered_map<OperatorId, std::vector<OperatorId>> producers;
    std::unordered_map<OperatorId, Host> pinned;
};

/// The physical topology the algorithm places onto. Nodes and links are exposed through views.
///
/// `linkList` stores the direct links L. The paper2 reachability is the transitive closure L+, which hasPath() and
/// hopDistance() derive on demand. Multi-hop forwarding itself is a decomposition concern (QueryDecomposer inserts the
/// intermediate network operators), so the placement algorithm only needs reachability and the shortest hop count.
/// A missing direct link has bandwidth zero.
class NodeTopology
{
public:
    void addNode(PlacementNode node);
    void addLink(PlacementLink link);

    [[nodiscard]] std::span<const PlacementNode> nodes() const;
    [[nodiscard]] std::span<const PlacementLink> links() const;
    /// Throws std::out_of_range if the worker is not part of the topology.
    [[nodiscard]] const PlacementNode& node(Host host) const;
    [[nodiscard]] bool contains(Host host) const;
    [[nodiscard]] bool hasDirectLink(Host from, Host to) const;
    /// Returns Bandwidth{0} when the direct link is unknown or absent.
    [[nodiscard]] Bandwidth bandwidthOf(Host from, Host to) const;

    /// The direct downstream and upstream neighbours, sorted and duplicate-free.
    [[nodiscard]] std::vector<Host> downstreamOf(const Host& host) const;
    [[nodiscard]] std::vector<Host> upstreamOf(const Host& host) const;

    /// True iff `target` is reachable from `from` in L+ (the transitive closure). A node reaches itself in zero hops.
    [[nodiscard]] bool hasPath(const Host& from, const Host& target) const;
    /// The paper's d(n, n'): the number of edges on a shortest directed path, zero for the same node. Empty when
    /// `target` is unreachable from `from` or when either node is not part of the topology.
    [[nodiscard]] std::optional<uint32_t> hopDistance(const Host& from, const Host& target) const;
    /// The paper's "topologically equivalent" relation: both nodes have exactly the same incoming and outgoing direct
    /// neighbour sets. Such a node can take over the other node's whole operator set without changing any edge.
    [[nodiscard]] bool topologicallyEquivalent(const Host& lhs, const Host& rhs) const;

private:
    struct LinkKey
    {
        Host from;
        Host to;
        friend constexpr auto operator<=>(const LinkKey&, const LinkKey&) = default;
    };

    std::vector<PlacementNode> nodeList;
    std::vector<PlacementLink> linkList;
    std::unordered_map<Host, size_t> index;
    std::map<LinkKey, Bandwidth> bandwidth;
    /// Adjacency of the direct links L, maintained by addLink() so reachability does not have to rescan linkList.
    std::unordered_map<Host, std::vector<Host>> downstreamNeighbours;
    std::unordered_map<Host, std::vector<Host>> upstreamNeighbours;
};

/// The paper's P: O -> N mapping. Hides the underlying map behind nodeOf/at/assign.
///
/// `at()` is the strict accessor used once the algorithm knows the operator is placed; `nodeOf()` is the checked
/// accessor used while building or moving the placement.
class OperatorPlacement
{
public:
    void assign(OperatorId id, Host host);
    void remove(OperatorId id);

    [[nodiscard]] bool contains(OperatorId id) const;
    /// Throws std::out_of_range if the operator has no assigned node.
    [[nodiscard]] Host at(OperatorId id) const;
    [[nodiscard]] std::optional<Host> nodeOf(OperatorId id) const;
    [[nodiscard]] size_t size() const;

    [[nodiscard]] auto begin() const { return placements.begin(); }

    [[nodiscard]] auto end() const { return placements.end(); }

private:
    std::unordered_map<OperatorId, Host> placements;
};

/// The complete, NES-independent input of the placement algorithm.
///
/// `operators` is the logical DAG (O, E), `nodes` is the physical topology (N, L, B), `demand` is the uniform
/// (F_o, M_o) of every operator, `beta` is the locality/cost tradeoff, `hopDecay` is the paper2 gamma in
/// gamma^d(n,n'), and `payment` configures the critical-value bid grid. The structure contains everything the
/// algorithm reads; it has no back-reference to NES plans, catalogs or configuration objects.
class PlacementInput
{
public:
    PlacementInput(
        OperatorGraph operators, NodeTopology nodes, OperatorDemand demand, Weight beta, Weight hopDecay, PaymentConfig payment = {})
        : operators(std::move(operators)), nodes(std::move(nodes)), demand(demand), beta(beta), hopDecay(hopDecay), payment(payment)
    {
    }

    OperatorGraph operators;
    NodeTopology nodes;
    OperatorDemand demand;
    Weight beta;
    /// gamma in the paper2 locality weight gamma^d(n,n'); 1 means no decay, values below 1 prefer fewer hops.
    Weight hopDecay;
    PaymentConfig payment;
};

/// The complete output of one placement run: the mapping plus the critical-value payments of the temporary workers.
class PlacementResult
{
public:
    PlacementResult(OperatorPlacement placement, PaymentLedger payments)
        : placement(std::move(placement)), payments(std::move(payments)) { }

    OperatorPlacement placement;
    PaymentLedger payments;
};

}
