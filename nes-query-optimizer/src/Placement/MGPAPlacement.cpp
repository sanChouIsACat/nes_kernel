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

#include <Metrics/Metrics.hpp>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <limits>
#include <map>
#include <optional>
#include <ranges>
#include <span>
#include <unordered_map>
#include <utility>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Placement/PlacementInput.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Traits/PlacementTrait.hpp>
#include <Util/Logger/Logger.hpp>
#include <ErrorHandling.hpp>
#include <WorkerCatalog.hpp>
#include <WorkerConfig.hpp>

namespace NES
{
namespace
{

/// Mutable per-worker state during placement: the static limits copied from PlacementNode plus the current usage.
/// A zero compute/memory limit means "not constrained"; maxCount is size_t::max() for an unlimited operator count.
struct NodeState
{
    NodeKind kind;
    Coefficient cost;
    size_t maxCount;
    ComputeCapacity maxCompute;
    MemoryCapacity maxMemory;
    size_t usedCount = 0;
    ComputeCapacity usedCompute{0};
    MemoryCapacity usedMemory{0};
};

/// A positive-delta migration candidate for one temporary worker.
struct ScoredOperator
{
    PlacementScore score;
    OperatorId operatorId;
};

/// Maps the existing Capacity variant to a comparable count; Unlimited becomes size_t::max().
size_t effectiveMaxCount(const Capacity& capacity)
{
    if (const auto* limited = std::get_if<CapacityKind::Limited>(&capacity))
    {
        return limited->value;
    }
    return std::numeric_limits<size_t>::max();
}

/// Checks all three capacity dimensions. A zero compute/memory limit or demand means that dimension is not constrained.
bool fits(const NodeState& node, ComputeCapacity compute, MemoryCapacity memory)
{
    if (node.usedCount >= node.maxCount)
    {
        return false;
    }
    const auto computeValue = compute.getRawValue();
    const auto memoryValue = memory.getRawValue();
    if (computeValue > 0 && node.maxCompute.getRawValue() > 0
        && node.usedCompute.getRawValue() + computeValue > node.maxCompute.getRawValue())
    {
        return false;
    }
    if (memoryValue > 0 && node.maxMemory.getRawValue() > 0 && node.usedMemory.getRawValue() + memoryValue > node.maxMemory.getRawValue())
    {
        return false;
    }
    return true;
}

/// Books one operator on a worker.
void reserve(NodeState& node, ComputeCapacity compute, MemoryCapacity memory)
{
    ++node.usedCount;
    node.usedCompute = ComputeCapacity{node.usedCompute.getRawValue() + compute.getRawValue()};
    node.usedMemory = MemoryCapacity{node.usedMemory.getRawValue() + memory.getRawValue()};
}

/// Exact inverse of reserve(), used when the baseline backtracks or MGPA moves an operator away.
void release(NodeState& node, ComputeCapacity compute, MemoryCapacity memory)
{
    INVARIANT(node.usedCount > 0, "Releasing a node slot that was never reserved");
    --node.usedCount;
    node.usedCompute = ComputeCapacity{node.usedCompute.getRawValue() - compute.getRawValue()};
    node.usedMemory = MemoryCapacity{node.usedMemory.getRawValue() - memory.getRawValue()};
}

/// The paper's two-phase placement, operating only on PlacementInput.
///
/// Phase 1 is placeBaseline(): Alg. 1, stable workers only, reverse topological order, greedy by W with backtracking.
/// Phase 2 is runMGPA(): Alg. 2, every temporary worker in a fixed order, eligibility + positive-delta selection.
/// W is evaluate(); eligibility is eligible(); capacity is checked by fits().
///
/// The class owns only the mutable capacity state and the derived ordering; it never touches NES plans or catalogs.
class PlacementProblem
{
public:
    explicit PlacementProblem(const PlacementInput& input, PlacementPhaseObserver* observer = nullptr) : input(input), observer(observer)
    {
        for (const auto& node : input.nodes.nodes())
        {
            nodes.emplace(
                node.host,
                NodeState{
                    .kind = node.kind,
                    .cost = node.energyCoefficient,
                    .maxCount = effectiveMaxCount(node.maxOperators),
                    .maxCompute = node.computeCapacity,
                    .maxMemory = node.memoryCapacity,
                    .usedCount = 0,
                    .usedCompute = ComputeCapacity{0},
                    .usedMemory = MemoryCapacity{0}});
        }
        for (const auto& link : input.nodes.links())
        {
            if (link.bandwidth > maxBandwidth)
            {
                maxBandwidth = link.bandwidth;
            }
        }
        order = reverseTopologicalOrder();
    }

    /// Runs baseline then MGPA and returns the final mapping. Throws PlacementFailure if the input is infeasible or
    /// if a postcondition is violated.
    [[nodiscard]] PlacementResult solve() const
    {
        auto state = nodes;
        OperatorPlacement placement;
        PaymentLedger payments;
        const auto baselineStart = Metrics::steadyNowNs();
        if (!placeBaseline(0, placement, state))
        {
            throw PlacementFailure("MGPA baseline could not place all operators on the stable workers");
        }
        report(
            Metrics::PlacementRecord::Phase::BASELINE,
            Metrics::MetricDurationNs{Metrics::steadyNowNs().getRawValue() - baselineStart.getRawValue()},
            Metrics::MetricBidCount{0});
        runMGPA(placement, state, payments);
        validate(placement, state);
        return PlacementResult{std::move(placement), std::move(payments)};
    }

private:
    /// Forwards one phase timing to the observer, if any. The algorithm itself never touches the metrics pipeline.
    void report(
        const Metrics::PlacementRecord::Phase phase, const Metrics::MetricDurationNs durationNs, const Metrics::MetricBidCount reruns) const
    {
        if (observer != nullptr)
        {
            observer->onPhase(input, phase, durationNs, reruns);
        }
    }

    const PlacementInput& input;
    PlacementPhaseObserver* observer;
    Bandwidth maxBandwidth{0};
    std::unordered_map<Host, NodeState> nodes;
    std::vector<OperatorId> order;

    /// Kahn's algorithm over producer -> consumer edges, reversed to sink-first order. The baseline needs every
    /// consumer placed before its producers so that W and connectivity can be evaluated. Building the order here
    /// makes the algorithm independent of the order in which the adapter added operators; a cycle is reported.
    [[nodiscard]] std::vector<OperatorId> reverseTopologicalOrder() const
    {
        std::unordered_map<OperatorId, size_t> remainingProducers;
        for (const auto id : input.operators.operators())
        {
            remainingProducers[id] = input.operators.producersOf(id).size();
        }
        std::vector<OperatorId> ready;
        for (const auto id : input.operators.operators())
        {
            if (remainingProducers.at(id) == 0)
            {
                ready.push_back(id);
            }
        }
        std::vector<OperatorId> topological;
        while (!ready.empty())
        {
            const auto id = ready.back();
            ready.pop_back();
            topological.push_back(id);
            for (const auto consumer : input.operators.consumersOf(id))
            {
                if (--remainingProducers.at(consumer) == 0)
                {
                    ready.push_back(consumer);
                }
            }
        }
        if (topological.size() != input.operators.operators().size())
        {
            throw PlacementFailure("MGPA operator graph contains a cycle");
        }
        std::ranges::reverse(topological);
        return topological;
    }

    /// The paper's g(n, n'): 1 on the same worker, otherwise B(n, n') / Bmax. Missing link or no bandwidth -> 0.
    [[nodiscard]] Weight localityWeight(const Host& from, const Host& to) const
    {
        if (from == to)
        {
            return Weight{1.0};
        }
        if (maxBandwidth.getRawValue() == 0)
        {
            return Weight{0.0};
        }
        return Weight{
            static_cast<double>(input.nodes.bandwidthOf(from, to).getRawValue()) / static_cast<double>(maxBandwidth.getRawValue())};
    }

    /// The paper's placement evaluation:
    ///   W(o, n) = beta * sum_{n'} g(n, n') / (k_{o,n'} + 1) - (1 - beta) * F_o(o) * c_n
    /// where n' ranges over the distinct workers of o's consumers and k_{o,n'} is how many consumers sit on n'. The
    /// denominator models the bandwidth shared by those consumers. F_o is uniform (input.demand.compute) and c_n is
    /// the worker's energy coefficient. The evaluation uses the current placement, so it also serves as the basis of
    /// a migration delta.
    [[nodiscard]] PlacementScore evaluate(OperatorId id, const Host& node, const OperatorPlacement& placement) const
    {
        return evaluateWithCost(id, node, nodes.at(node).cost, placement);
    }

    /// Same W as evaluate(), but with an explicit node cost. The payment integral re-evaluates the allocation for
    /// hypothetical bids s > alphaHat, so it must override the temporary worker's reported coefficient without
    /// mutating the topology.
    [[nodiscard]] PlacementScore
    evaluateWithCost(OperatorId id, const Host& node, Coefficient nodeCost, const OperatorPlacement& placement) const
    {
        std::map<Host, size_t> consumersPerNode;
        for (const auto consumer : input.operators.consumersOf(id))
        {
            ++consumersPerNode[placement.nodeOf(consumer).value()];
        }
        Weight locality{0.0};
        for (const auto& [target, count] : consumersPerNode)
        {
            locality += localityWeight(node, target) / static_cast<double>(count + 1);
        }
        const auto cost = PlacementScore{
            -(1.0 - input.beta.getRawValue()) * static_cast<double>(input.demand.compute.getRawValue()) * nodeCost.getRawValue()};
        return PlacementScore{input.beta.getRawValue() * locality.getRawValue()} + cost;
    }

    /// Baseline feasibility for the already-placed side: every consumer of `id` must be on `node` or directly
    /// reachable from it. Producers are not checked here because reverse topological order places them later; the
    /// final validate() pass checks every edge.
    [[nodiscard]] bool connects(OperatorId id, const Host& node, const OperatorPlacement& placement) const
    {
        for (const auto consumer : input.operators.consumersOf(id))
        {
            const auto consumerNode = placement.nodeOf(consumer);
            if (!consumerNode.has_value())
            {
                continue;
            }
            if (*consumerNode != node && !input.nodes.hasDirectLink(node, *consumerNode))
            {
                return false;
            }
        }
        return true;
    }

    /// MGPA eligibility: an operator may claim a temporary worker only if every producer and every consumer is either
    /// already on that worker or connected by a direct link. Checking both sides keeps the reachability constraint
    /// intact after the move.
    [[nodiscard]] bool eligible(OperatorId id, const Host& node, const OperatorPlacement& placement) const
    {
        for (const auto producer : input.operators.producersOf(id))
        {
            const auto producerNode = placement.nodeOf(producer).value();
            if (producerNode != node && !input.nodes.hasDirectLink(producerNode, node))
            {
                return false;
            }
        }
        for (const auto consumer : input.operators.consumersOf(id))
        {
            const auto consumerNode = placement.nodeOf(consumer).value();
            if (consumerNode != node && !input.nodes.hasDirectLink(node, consumerNode))
            {
                return false;
            }
        }
        return true;
    }

    /// Paper Alg. 1: reverse topological greedy placement on STABLE workers with backtracking.
    ///
    /// Candidates are stable workers that still fit and stay connected to the already-placed consumers. They are
    /// tried in descending W order (host ascending on ties). If the recursive suffix fails, the candidate is undone
    /// and the next one is tried. Pinned sources/sinks are fixed and do not consume capacity. Worst case this is
    /// exponential, exactly as in the paper; plans in the intended setting are small.
    bool placeBaseline(size_t index, OperatorPlacement& placement, std::unordered_map<Host, NodeState>& state) const
    {
        if (index == order.size())
        {
            return true;
        }
        const auto id = order[index];
        if (const auto pinnedHost = input.operators.pinnedHostOf(id); pinnedHost.has_value())
        {
            if (!state.contains(*pinnedHost))
            {
                return false;
            }
            placement.assign(id, *pinnedHost);
            if (placeBaseline(index + 1, placement, state))
            {
                return true;
            }
            placement.remove(id);
            return false;
        }

        std::vector<Host> candidates;
        for (const auto& node : input.nodes.nodes())
        {
            if (node.kind != NodeKind::STABLE)
            {
                continue;
            }
            const auto& nodeState = state.at(node.host);
            if (!fits(nodeState, input.demand.compute, input.demand.memory) || !connects(id, node.host, placement))
            {
                continue;
            }
            candidates.push_back(node.host);
        }
        std::ranges::sort(
            candidates,
            [&](const Host& lhs, const Host& rhs)
            {
                const auto lhsValue = evaluate(id, lhs, placement);
                const auto rhsValue = evaluate(id, rhs, placement);
                if (lhsValue != rhsValue)
                {
                    return lhsValue > rhsValue;
                }
                return lhs.getRawValue() < rhs.getRawValue();
            });

        for (const auto& host : candidates)
        {
            placement.assign(id, host);
            reserve(state.at(host), input.demand.compute, input.demand.memory);
            if (placeBaseline(index + 1, placement, state))
            {
                return true;
            }
            release(state.at(host), input.demand.compute, input.demand.memory);
            placement.remove(id);
        }
        return false;
    }

    /// Paper Alg. 2: let temporary workers claim operators.
    ///
    /// Temporary workers are visited in a fixed, host-sorted order. For one worker, eligible operators are those that
    /// are not pinned, currently on a stable worker, and satisfy eligible(). The migration delta is
    /// W(o, temporary) - W(o, current), i.e. the paper's Delta; only positive deltas are candidates.
    ///
    /// With one uniform (F_o, M_o) per operator the 2D knapsack becomes a cardinality knapsack: sorting by delta and
    /// taking the positive prefix while fits() holds is optimal for that capacity. If operator-specific demands are
    /// added later, replace this prefix with a 2D DP.
    ///
    /// The delta is evaluated against the placement at the start of this temporary worker. This follows the paper's
    /// myopic Delta and does not re-evaluate the effect on predecessors.
    [[nodiscard]] ComputeCapacity allocatedCompute(const std::vector<OperatorId>& selected) const
    {
        return ComputeCapacity{static_cast<uint64_t>(input.demand.compute.getRawValue() * static_cast<uint64_t>(selected.size()))};
    }

    /// Computes the operator set a temporary worker would claim at a given bid. It is the same cardinality-knapsack
    /// prefix that runMGPA applies, but it does not mutate the placement or the capacity state. The payment integral
    /// calls it for each hypothetical bid s > alphaHat with the placement from before the worker's move.
    [[nodiscard]] std::vector<OperatorId>
    allocate(const Host& temporaryHost, Coefficient temporaryCost, const OperatorPlacement& placement) const
    {
        std::vector<ScoredOperator> candidates;
        for (const auto id : order)
        {
            if (input.operators.isPinned(id))
            {
                continue;
            }
            const auto current = placement.nodeOf(id).value();
            if (nodes.at(current).kind == NodeKind::TEMPORARY)
            {
                continue;
            }
            if (!eligible(id, temporaryHost, placement))
            {
                continue;
            }
            const auto delta = evaluateWithCost(id, temporaryHost, temporaryCost, placement)
                - evaluateWithCost(id, current, nodes.at(current).cost, placement);
            if (delta > PlacementScore{0.0})
            {
                candidates.push_back(ScoredOperator{.score = delta, .operatorId = id});
            }
        }
        std::ranges::sort(
            candidates,
            [](const ScoredOperator& lhs, const ScoredOperator& rhs)
            {
                if (lhs.score != rhs.score)
                {
                    return lhs.score > rhs.score;
                }
                return lhs.operatorId.getRawValue() < rhs.operatorId.getRawValue();
            });

        auto temporaryState = nodes.at(temporaryHost);
        std::vector<OperatorId> selected;
        for (const auto& candidate : candidates)
        {
            if (!fits(temporaryState, input.demand.compute, input.demand.memory))
            {
                break;
            }
            selected.push_back(candidate.operatorId);
            reserve(temporaryState, input.demand.compute, input.demand.memory);
        }
        return selected;
    }

    /// Critical-value payment for one temporary worker. Let alphaHat be its reported coefficient and X(s) the compute
    /// it would be allocated at bid s. The payment is
    ///   t = alphaHat * X(alphaHat) + sum_{s > alphaHat} X(s) * bidStep
    /// and the per-unit reward is r = t / X(alphaHat) (zero when the worker received nothing). X(s) is recomputed with
    /// allocate() against the placement from before the worker's move, which is exactly the allocation the worker
    /// would get if it bid s instead of alphaHat.
    /// Returns how many bids the critical-value integral evaluated for this worker.
    Metrics::MetricBidCount recordPayment(
        PaymentLedger& payments, const Host& host, const OperatorPlacement& placementBefore, const std::vector<OperatorId>& selected) const
    {
        const auto alphaHat = nodes.at(host).cost;
        const auto paymentStart = Metrics::steadyNowNs();
        const auto xHat = allocatedCompute(selected);
        Payment total{alphaHat.getRawValue() * static_cast<double>(xHat.getRawValue())};
        uint32_t reruns = 0;
        const auto stepValue = input.payment.bidStep.getRawValue();
        if (stepValue > 0)
        {
            /// Iterate the grid {step, 2*step, ...} by index instead of accumulating doubles. Accumulation would
            /// produce values like 0.9999999999999999 for a bid that should be exactly 1.0, which changes whether
            /// the operator still has a positive delta.
            const auto firstBid = static_cast<uint64_t>(std::floor(alphaHat.getRawValue() / stepValue)) + 1;
            const auto lastBid = static_cast<uint64_t>(std::floor(input.payment.alphaBar.getRawValue() / stepValue + 1e-12));
            for (auto index = firstBid; index <= lastBid; ++index)
            {
                const auto bid = Coefficient{static_cast<double>(index) * stepValue};
                const auto bidAllocation = allocate(host, bid, placementBefore);
                const auto x = allocatedCompute(bidAllocation);
                total = total + Payment{stepValue * static_cast<double>(x.getRawValue())};
                ++reruns;
            }
        }
        const auto unit = UnitReward{xHat.getRawValue() > 0 ? total.getRawValue() / static_cast<double>(xHat.getRawValue()) : 0.0};
        payments.record(
            NodePayment{
                .worker = host,
                .total = total,
                .unit = unit,
                .allocatedCompute = xHat,
                .alphaReported = alphaHat,
                .claimedOperators = selected,
                .paymentNs = Metrics::MetricDurationNs{Metrics::steadyNowNs().getRawValue() - paymentStart.getRawValue()}});
        return Metrics::MetricBidCount{reruns};
    }

    void runMGPA(OperatorPlacement& placement, std::unordered_map<Host, NodeState>& state, PaymentLedger& payments) const
    {
        std::vector<Host> temporaryHosts;
        for (const auto& node : input.nodes.nodes())
        {
            if (node.kind == NodeKind::TEMPORARY)
            {
                temporaryHosts.push_back(node.host);
            }
        }
        std::ranges::sort(temporaryHosts, [](const Host& lhs, const Host& rhs) { return lhs.getRawValue() < rhs.getRawValue(); });

        auto claimNs = Metrics::MetricDurationNs{0};
        auto paymentNs = Metrics::MetricDurationNs{0};
        auto reruns = Metrics::MetricBidCount{0};
        for (const auto& temporaryHost : temporaryHosts)
        {
            const auto placementBefore = placement;
            const auto claimStart = Metrics::steadyNowNs();
            const auto selected = allocate(temporaryHost, nodes.at(temporaryHost).cost, placement);
            for (const auto id : selected)
            {
                const auto current = placement.nodeOf(id).value();
                release(state.at(current), input.demand.compute, input.demand.memory);
                placement.assign(id, temporaryHost);
                reserve(state.at(temporaryHost), input.demand.compute, input.demand.memory);
                NES_DEBUG("MGPA moved operator {} from {} to {}", id, current, temporaryHost);
            }
            claimNs = Metrics::MetricDurationNs{claimNs.getRawValue() + Metrics::steadyNowNs().getRawValue() - claimStart.getRawValue()};

            const auto paymentStart = Metrics::steadyNowNs();
            reruns = Metrics::MetricBidCount{
                reruns.getRawValue() + recordPayment(payments, temporaryHost, placementBefore, selected).getRawValue()};
            paymentNs
                = Metrics::MetricDurationNs{paymentNs.getRawValue() + Metrics::steadyNowNs().getRawValue() - paymentStart.getRawValue()};
        }
        report(Metrics::PlacementRecord::Phase::KNAPSACK, claimNs, Metrics::MetricBidCount{0});
        report(Metrics::PlacementRecord::Phase::PAYMENT, paymentNs, reruns);
    }

    /// Final safety net: every operator is placed exactly once, every edge is co-located or a direct link, and no
    /// worker exceeds its count/compute/memory limits. A violation means a bug or an infeasible input, so it is
    /// reported as a placement failure instead of producing a broken plan.
    void validate(const OperatorPlacement& placement, const std::unordered_map<Host, NodeState>& state) const
    {
        if (placement.size() != order.size())
        {
            throw PlacementFailure("MGPA placement does not cover every operator");
        }
        for (const auto id : order)
        {
            const auto node = placement.nodeOf(id);
            if (!node.has_value())
            {
                throw PlacementFailure("MGPA placement is missing operator {}", id);
            }
            for (const auto consumer : input.operators.consumersOf(id))
            {
                const auto consumerNode = placement.nodeOf(consumer).value();
                if (*node != consumerNode && !input.nodes.hasDirectLink(*node, consumerNode))
                {
                    throw PlacementFailure(
                        "MGPA placement violates connectivity between operator {} on {} and its consumer {} on {}",
                        id,
                        *node,
                        consumer,
                        consumerNode);
                }
            }
        }
        for (const auto& [host, node] : state)
        {
            if (node.usedCount > node.maxCount
                || (node.maxCompute.getRawValue() > 0 && node.usedCompute.getRawValue() > node.maxCompute.getRawValue())
                || (node.maxMemory.getRawValue() > 0 && node.usedMemory.getRawValue() > node.maxMemory.getRawValue()))
            {
                throw PlacementFailure("MGPA placement exceeds the capacity of worker {}", host);
            }
        }
    }
};

/// NES adapter: recursively writes the mapping into PlacementTrait. This is the only place where the algorithm's
/// OperatorPlacement becomes part of a LogicalPlan.
LogicalOperator addPlacementTrait(const LogicalOperator& op, const OperatorPlacement& placement)
{
    auto traitSet = op.getTraitSet();
    USED_IN_DEBUG auto added = traitSet.tryInsert(PlacementTrait(placement.at(op.getId())));
    INVARIANT(added, "There should not have been a placement trait");
    return op.withTraitSet(traitSet).withChildren(
        op.getChildren() | std::views::transform([&placement](const LogicalOperator& child) { return addPlacementTrait(child, placement); })
        | std::ranges::to<std::vector>());
}

}

/// Pure entry point. It has no NES plan/catalog access and is safe to call directly from tests.
PlacementResult placeMGPA(const PlacementInput& input, PlacementPhaseObserver* observer)
{
    return PlacementProblem(input, observer).solve();
}

/// Adapter from NES to the pure input:
/// - operators: every LogicalOperator in sink-first BFS order; an edge is (child, parent) because data flows from the
///   child to the parent; sources/sinks are pinned to their declared host;
/// - nodes: one PlacementNode per WorkerConfig with the worker's kind, F_n, M_n, alpha and maxOperators;
/// - links: one direct PlacementLink per declared downstream edge with the catalog bandwidth;
/// - demand/beta: the optimizer configuration's uniform F_o/M_o and beta.
PlacementInput MGPAOperatorPlacer::buildInput(const LogicalPlan& logicalPlan) const
{
    OperatorGraph graph;
    const auto root = logicalPlan.getRootOperators().front();
    for (const auto& op : BFSRange(root))
    {
        graph.addOperator(op.getId());
        for (const auto& child : op.getChildren())
        {
            graph.addEdge(PlacementEdge{.producer = child.getId(), .consumer = op.getId()});
        }
        if (auto source = op.tryGetAs<SourceDescriptorLogicalOperator>())
        {
            graph.pin(op.getId(), source->get().getSourceDescriptor().getHost());
        }
        else if (auto sink = op.tryGetAs<SinkLogicalOperator>())
        {
            if (const auto descriptor = sink->get().getSinkDescriptor(); descriptor.has_value())
            {
                graph.pin(op.getId(), descriptor->getHost());
            }
        }
    }

    NodeTopology nodeTopology;
    const auto& catalogTopology = workerCatalog->getTopology();
    for (const auto& worker : workerCatalog->getAllWorkers())
    {
        nodeTopology.addNode(
            PlacementNode{
                .host = worker.host,
                .kind = worker.kind,
                .computeCapacity = worker.computeCapacity,
                .memoryCapacity = worker.memoryCapacity,
                .energyCoefficient = worker.energyCoefficient,
                .maxOperators = worker.maxOperators});
        for (const auto& downstream : worker.downstream)
        {
            nodeTopology.addLink(
                PlacementLink{.from = worker.host, .to = downstream, .bandwidth = catalogTopology.bandwidthOf(worker.host, downstream)});
        }
    }

    return PlacementInput{
        std::move(graph),
        std::move(nodeTopology),
        OperatorDemand{.compute = configuration.operatorComputeDemand, .memory = configuration.operatorMemoryDemand},
        configuration.beta,
        PaymentConfig{.alphaBar = configuration.alphaBar, .bidStep = configuration.bidStep}};
}

/// Runs the pure algorithm on the adapter input. The result contains the paper's P: O -> N and the payments.
PlacementResult MGPAOperatorPlacer::place(const LogicalPlan& logicalPlan, PlacementPhaseObserver* observer) const
{
    return placeMGPA(buildInput(logicalPlan), observer);
}

/// NES integration: serializes place() into PlacementTrait so QueryDecomposer can partition the plan.
PlacementResult MGPAOperatorPlacer::apply(LogicalPlan& logicalPlan, PlacementPhaseObserver* observer)
{
    auto result = place(logicalPlan, observer);
    logicalPlan = LogicalPlan(logicalPlan.getQueryId(), {addPlacementTrait(logicalPlan.getRootOperators().front(), result.placement)});
    return result;
}

}
