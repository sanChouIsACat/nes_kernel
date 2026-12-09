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
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <ranges>
#include <span>
#include <unordered_map>
#include <unordered_set>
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

/// One atomic placement unit: either the singleton {o} or the whole preimage P^{-1}(n_j) of a stable node that is
/// topologically equivalent to the temporary node. A unit is claimed or rejected as a whole.
using PlacementUnit = std::vector<OperatorId>;

/// A positive-delta unit candidate for one temporary worker.
struct ScoredUnit
{
    PlacementScore score;
    PlacementUnit operators;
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
/// Phase 2 is runMGPA(): Alg. 2, every temporary worker in a fixed order, atomic unit eligibility plus a knapsack over
/// those units. W is evaluate(), eligibility is eligibleUnits(), reachability is NodeTopology::hasPath(), and capacity
/// is checked by fits().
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
        order = reverseTopologicalOrder();

        // Natural upper bounds for the two terms of W. L_max is the number of data-flow edges:
        // every edge contributes at most 1/(k+1) <= 1 to the locality sum. C_max is the sum over
        // operators of F_o(o) * max_n c_n; every actual placement is bounded by it. The payment
        // integral also evaluates hypothetical bids up to alpha_bar, so include alpha_bar in the
        // cost bound as well.
        double maximumCost = 0.0;
        for (const auto& node : input.nodes.nodes())
        {
            maximumCost = std::max(maximumCost, node.energyCoefficient.getRawValue());
        }
        maximumCost = std::max(maximumCost, input.payment.alphaBar.getRawValue());
        for (const auto id : order)
        {
            localityBound += static_cast<double>(input.operators.consumersOf(id).size());
            costBound += static_cast<double>(input.demand.compute.getRawValue()) * maximumCost;
        }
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
    std::unordered_map<Host, NodeState> nodes;
    std::vector<OperatorId> order;
    double localityBound{0.0};
    double costBound{0.0};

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

    /// The paper2 locality weight: gamma^d(n,n'), 1 on the same worker, 0 when n' is unreachable from n. d is the
    /// shortest directed hop count, so a longer forwarding path never scores better than a shorter one.
    [[nodiscard]] Weight localityWeight(const Host& from, const Host& to) const
    {
        if (from == to)
        {
            return Weight{1.0};
        }
        const auto distance = input.nodes.hopDistance(from, to);
        if (!distance.has_value())
        {
            return Weight{0.0};
        }
        return Weight{std::pow(input.hopDecay.getRawValue(), static_cast<double>(*distance))};
    }

    /// The paper2 placement evaluation:
    ///   W(o, n) = beta * sum_{n'} gamma^d(n,n') / (k_{o,n'} + 1) - (1 - beta) * F_o(o) * c_n
    /// where n' ranges over the distinct workers of o's consumers and k_{o,n'} is how many consumers sit on n'. The
    /// denominator models the shared locality weight of those consumers. F_o is uniform (input.demand.compute) and c_n
    /// is the worker's energy coefficient. The evaluation uses the current placement, so it also serves as the basis of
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
        // Normalize both terms with their natural upper bounds. Without this the locality and
        // cost terms have different scales and beta does not express a meaningful tradeoff.
        const auto localityTerm = localityBound > 0.0
            ? input.beta.getRawValue() * locality.getRawValue() / localityBound
            : 0.0;
        const auto costTerm = costBound > 0.0
            ? (1.0 - input.beta.getRawValue()) * static_cast<double>(input.demand.compute.getRawValue()) * nodeCost.getRawValue()
                / costBound
            : 0.0;
        return PlacementScore{localityTerm - costTerm};
    }

    /// Baseline feasibility for the already-placed side: every consumer of `id` must be on `node` or reachable from it
    /// through the topology (L+). Producers are not checked here because reverse topological order places them later;
    /// the final validate() pass checks every edge.
    [[nodiscard]] bool connects(OperatorId id, const Host& node, const OperatorPlacement& placement) const
    {
        for (const auto consumer : input.operators.consumersOf(id))
        {
            const auto consumerNode = placement.nodeOf(consumer);
            if (!consumerNode.has_value())
            {
                continue;
            }
            if (*consumerNode != node && !input.nodes.hasPath(node, *consumerNode))
            {
                return false;
            }
        }
        return true;
    }

    /// MGPA eligibility of one atomic placement unit: after moving the whole unit to `node`, every edge that leaves the
    /// unit must still satisfy reachability. Edges with both endpoints inside the unit stay co-located and need no path.
    /// Checking both producer and consumer sides keeps the reachability constraint intact after the move.
    [[nodiscard]] bool eligibleAsUnit(const PlacementUnit& unit, const Host& node, const OperatorPlacement& placement) const
    {
        const std::unordered_set<OperatorId> members(unit.begin(), unit.end());
        for (const auto id : unit)
        {
            for (const auto producer : input.operators.producersOf(id))
            {
                if (members.contains(producer))
                {
                    continue;
                }
                const auto producerNode = placement.at(producer);
                if (producerNode != node && !input.nodes.hasPath(producerNode, node))
                {
                    return false;
                }
            }
            for (const auto consumer : input.operators.consumersOf(id))
            {
                if (members.contains(consumer))
                {
                    continue;
                }
                const auto consumerNode = placement.at(consumer);
                if (consumerNode != node && !input.nodes.hasPath(node, consumerNode))
                {
                    return false;
                }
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
            /// Pinned operators are not moved, but their consumers are already placed (reverse topological order).
            /// Reject the pinned host if the consumer is not reachable from it; otherwise the final validation would
            /// fail with no way to backtrack the consumer.
            if (!connects(id, *pinnedHost, placement))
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

    /// Paper Alg. 2: let temporary workers claim atomic placement units.
    ///
    /// Temporary workers are visited in a fixed, host-sorted order. For one worker, eligibleUnits() returns the
    /// disjoint units it may claim: singleton operators and the whole preimage of a topologically equivalent stable
    /// worker. The migration delta of a unit is the sum of the per-operator deltas W(o, temporary) - W(o, current),
    /// i.e. the paper's Delta generalized from an operator to a unit. Only positive-delta units are candidates.
    ///
    /// With one uniform (F_o, M_o) per operator a unit's capacity weight is its operator count, so the 2D knapsack
    /// becomes a 1D 0/1 knapsack over units. This is exact for the uniform demand model and, unlike the old positive
    /// prefix, it can take a multi-operator bundle only as a whole.
    ///
    /// The delta is evaluated against the placement at the start of this temporary worker. This follows the paper's
    /// myopic Delta and does not re-evaluate the effect on predecessors.
    [[nodiscard]] ComputeCapacity allocatedCompute(const std::vector<OperatorId>& selected) const
    {
        return ComputeCapacity{static_cast<uint64_t>(input.demand.compute.getRawValue() * static_cast<uint64_t>(selected.size()))};
    }

    /// The paper's Delta over one atomic unit: sum_{o in unit} W(o, temporary) - W(o, current), evaluated against the
    /// placement from before the temporary worker's move.
    [[nodiscard]] PlacementScore migrationDelta(
        const PlacementUnit& unit, const Host& temporaryHost, Coefficient temporaryCost, const OperatorPlacement& placement) const
    {
        PlacementScore delta{0.0};
        for (const auto id : unit)
        {
            const auto current = placement.at(id);
            delta += evaluateWithCost(id, temporaryHost, temporaryCost, placement)
                - evaluateWithCost(id, current, nodes.at(current).cost, placement);
        }
        return delta;
    }

    /// Paper2 eligibility: returns the atomic placement units a temporary worker may claim.
    ///
    /// For every stable worker that is topologically equivalent to the temporary worker, the whole preimage
    /// P^{-1}(n_j) forms one bundle unit; its members are not offered as singletons, so such a stable worker can only
    /// be taken over as a whole. A bundle that contains a pinned operator is not offered at all, because pinned
    /// sources/sinks must not move. Every other operator that satisfies the connectivity condition becomes its own
    /// singleton unit. The returned units are pairwise disjoint.
    [[nodiscard]] std::vector<PlacementUnit> eligibleUnits(const Host& temporaryHost, const OperatorPlacement& placement) const
    {
        std::vector<PlacementUnit> units;
        std::unordered_set<OperatorId> grouped;

        for (const auto& node : input.nodes.nodes())
        {
            if (node.kind != NodeKind::STABLE || !input.nodes.topologicallyEquivalent(temporaryHost, node.host))
            {
                continue;
            }
            PlacementUnit bundle;
            bool containsPinned = false;
            for (const auto id : order)
            {
                const auto current = placement.nodeOf(id);
                if (!current.has_value() || *current != node.host)
                {
                    continue;
                }
                if (input.operators.isPinned(id))
                {
                    containsPinned = true;
                    break;
                }
                bundle.push_back(id);
            }
            if (containsPinned || bundle.empty())
            {
                continue;
            }
            std::ranges::sort(bundle, [](OperatorId lhs, OperatorId rhs) { return lhs.getRawValue() < rhs.getRawValue(); });
            if (!eligibleAsUnit(bundle, temporaryHost, placement))
            {
                continue;
            }
            for (const auto id : bundle)
            {
                grouped.insert(id);
            }
            units.push_back(std::move(bundle));
        }

        for (const auto id : order)
        {
            if (grouped.contains(id) || input.operators.isPinned(id))
            {
                continue;
            }
            const auto current = placement.at(id);
            if (nodes.at(current).kind == NodeKind::TEMPORARY)
            {
                continue;
            }
            const PlacementUnit singleton{id};
            if (eligibleAsUnit(singleton, temporaryHost, placement))
            {
                units.push_back(singleton);
            }
        }

        std::ranges::sort(
            units,
            [](const PlacementUnit& lhs, const PlacementUnit& rhs) { return lhs.front().getRawValue() < rhs.front().getRawValue(); });
        return units;
    }

    /// Number of uniform operators the worker can still take, considering all three capacity dimensions. A zero
    /// compute/memory limit means that dimension is not constrained, exactly as in fits().
    [[nodiscard]] size_t availableOperatorSlots(const NodeState& node) const
    {
        size_t slots = node.maxCount > node.usedCount ? node.maxCount - node.usedCount : 0;
        const auto computeDemand = input.demand.compute.getRawValue();
        if (computeDemand > 0 && node.maxCompute.getRawValue() > 0)
        {
            const auto remainingCompute = node.maxCompute.getRawValue() > node.usedCompute.getRawValue()
                ? node.maxCompute.getRawValue() - node.usedCompute.getRawValue()
                : 0;
            slots = std::min(slots, static_cast<size_t>(remainingCompute / computeDemand));
        }
        const auto memoryDemand = input.demand.memory.getRawValue();
        if (memoryDemand > 0 && node.maxMemory.getRawValue() > 0)
        {
            const auto remainingMemory = node.maxMemory.getRawValue() > node.usedMemory.getRawValue()
                ? node.maxMemory.getRawValue() - node.usedMemory.getRawValue()
                : 0;
            slots = std::min(slots, static_cast<size_t>(remainingMemory / memoryDemand));
        }
        return std::min(slots, order.size());
    }

    /// Computes the operator set a temporary worker would claim at a given bid. It is the same unit knapsack that
    /// runMGPA applies, but it does not mutate the placement or the capacity state. The payment integral calls it for
    /// each hypothetical bid s > alphaHat with the placement from before the worker's move.
    [[nodiscard]] std::vector<OperatorId>
    allocate(const Host& temporaryHost, Coefficient temporaryCost, const OperatorPlacement& placement) const
    {
        const auto capacity = availableOperatorSlots(nodes.at(temporaryHost));
        if (capacity == 0)
        {
            return {};
        }

        std::vector<ScoredUnit> candidates;
        for (auto& unit : eligibleUnits(temporaryHost, placement))
        {
            const auto delta = migrationDelta(unit, temporaryHost, temporaryCost, placement);
            if (delta > PlacementScore{0.0})
            {
                candidates.push_back(ScoredUnit{.score = delta, .operators = std::move(unit)});
            }
        }
        if (candidates.empty())
        {
            return {};
        }

        /// 0/1 knapsack over units: a bundle of k operators has weight k and is either taken completely or not at all.
        constexpr auto unreachableScore = -std::numeric_limits<double>::infinity();
        std::vector<double> best(capacity + 1, unreachableScore);
        best[0] = 0.0;
        std::vector<std::vector<uint8_t>> takes(candidates.size(), std::vector<uint8_t>(capacity + 1, 0));
        for (size_t index = 0; index < candidates.size(); ++index)
        {
            const auto weight = candidates[index].operators.size();
            if (weight > capacity)
            {
                continue;
            }
            for (size_t slots = capacity; slots >= weight; --slots)
            {
                const auto previous = best[slots - weight];
                if (previous == unreachableScore)
                {
                    continue;
                }
                const auto value = previous + candidates[index].score.getRawValue();
                if (value > best[slots])
                {
                    best[slots] = value;
                    takes[index][slots] = 1;
                }
            }
        }

        /// On equal total value prefer fewer occupied slots, which keeps the placement deterministic and leaves room
        /// for later temporary workers.
        size_t chosenSlots = 0;
        for (size_t slots = 1; slots <= capacity; ++slots)
        {
            if (best[slots] > best[chosenSlots])
            {
                chosenSlots = slots;
            }
        }

        std::vector<OperatorId> selected;
        for (size_t index = candidates.size(); index > 0; --index)
        {
            const auto candidateIndex = index - 1;
            if (takes[candidateIndex][chosenSlots] == 0)
            {
                continue;
            }
            selected.insert(selected.end(), candidates[candidateIndex].operators.begin(), candidates[candidateIndex].operators.end());
            chosenSlots -= candidates[candidateIndex].operators.size();
        }
        std::ranges::sort(selected, [](OperatorId lhs, OperatorId rhs) { return lhs.getRawValue() < rhs.getRawValue(); });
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
            /// the unit still has a positive delta.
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

    /// Final safety net: every operator is placed exactly once, every edge is co-located or reachable through the
    /// topology (L+), and no worker exceeds its count/compute/memory limits. A violation means a bug or an infeasible
    /// input, so it is reported as a placement failure instead of producing a broken plan.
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
                if (*node != consumerNode && !input.nodes.hasPath(*node, consumerNode))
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
/// - demand/beta/hopDecay: the optimizer configuration's uniform F_o/M_o, beta and hop-decay gamma.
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
        configuration.hopDecay,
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
