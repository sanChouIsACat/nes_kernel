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

#include <Placement/PlacementMetrics.hpp>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <unordered_set>
#include <vector>

#include <Metrics/Metrics.hpp>

namespace NES
{
namespace
{

Metrics::MetricWorkerCount temporaryNodeCount(const PlacementInput& input)
{
    return Metrics::MetricWorkerCount{static_cast<uint32_t>(
        std::ranges::count_if(input.nodes.nodes(), [](const PlacementNode& node) { return node.kind == NodeKind::TEMPORARY; }))};
}

Metrics::MetricBidCount paymentGridSize(const PlacementInput& input)
{
    const auto step = input.payment.bidStep.getRawValue();
    if (step <= 0)
    {
        return Metrics::MetricBidCount{0};
    }
    return Metrics::MetricBidCount{static_cast<uint32_t>(std::floor(input.payment.alphaBar.getRawValue() / step + 1e-12))};
}

}

Metrics::MetricOperatorCount countLogicalOperators(const LogicalPlan& plan)
{
    /// `getRootOperators()` returns by value: keep the vector alive, otherwise begin() and end() belong to two
    /// different temporaries.
    const auto roots = plan.getRootOperators();
    std::unordered_set<OperatorId> visited;
    std::vector<LogicalOperator> stack(roots.begin(), roots.end());
    while (not stack.empty())
    {
        auto current = stack.back();
        stack.pop_back();
        if (not visited.insert(current.getId()).second)
        {
            continue;
        }
        for (const auto& child : current.getChildren())
        {
            stack.push_back(child);
        }
    }
    return Metrics::MetricOperatorCount{static_cast<uint32_t>(visited.size())};
}

void recordPlacementPhase(
    const DistributedQueryId& queryId,
    const PlacementInput& input,
    const Metrics::PlacementRecord::Phase phase,
    const Metrics::MetricDurationNs durationNs,
    const Metrics::MetricBidCount reruns)
{
    auto& metrics = Metrics::MetricsPipeline::instance();
    if (not metrics.running())
    {
        return;
    }

    Metrics::PlacementRecord record;
    Metrics::assignQueryId(record.queryId, queryId.view());
    record.phase = phase;
    record.durationNs = durationNs;
    record.timeNs = Metrics::steadyNowNs();
    record.opCount = Metrics::MetricOperatorCount{static_cast<uint32_t>(input.operators.operators().size())};
    record.nodeCount = Metrics::MetricWorkerCount{static_cast<uint32_t>(input.nodes.nodes().size())};
    record.tempNodeCount = temporaryNodeCount(input);
    record.gridSize = paymentGridSize(input);
    record.reruns = reruns;
    record.feasible = true;
    metrics.record(record);
}

void recordPlacementPhase(
    const DistributedQueryId& queryId,
    const Metrics::PlacementRecord::Phase phase,
    const Metrics::MetricDurationNs durationNs,
    const Metrics::MetricOperatorCount opCount,
    const Metrics::MetricWorkerCount nodeCount,
    const Metrics::MetricWorkerCount tempNodeCount)
{
    auto& metrics = Metrics::MetricsPipeline::instance();
    if (not metrics.running())
    {
        return;
    }

    Metrics::PlacementRecord record;
    Metrics::assignQueryId(record.queryId, queryId.view());
    record.phase = phase;
    record.durationNs = durationNs;
    record.timeNs = Metrics::steadyNowNs();
    record.opCount = opCount;
    record.nodeCount = nodeCount;
    record.tempNodeCount = tempNodeCount;
    record.feasible = true;
    metrics.record(record);
}

void recordPayments(const DistributedQueryId& queryId, const PaymentLedger& payments, const ComputeCapacity operatorDemand)
{
    auto& metrics = Metrics::MetricsPipeline::instance();
    if (not metrics.running())
    {
        return;
    }

    for (const auto& payment : payments.payments())
    {
        Metrics::PaymentRecord summary;
        Metrics::assignQueryId(summary.queryId, queryId.view());
        const auto worker = payment.worker.view();
        std::memcpy(summary.worker, worker.data(), std::min(worker.size(), static_cast<size_t>(Metrics::HOST_NAME_LENGTH - 1)));
        summary.operatorId = OperatorId{OperatorId::INVALID};
        summary.unitReward = payment.unit;
        summary.allocatedCompute = payment.allocatedCompute;
        summary.nodeTotal = payment.total;
        summary.alphaReported = payment.alphaReported;
        summary.paymentNs = payment.paymentNs;
        summary.timeNs = Metrics::steadyNowNs();
        metrics.record(summary);

        /// The critical-value payment is a per-node amount; the per-operator share is what A3 attributes the cost to.
        for (const auto operatorId : payment.claimedOperators)
        {
            Metrics::PaymentRecord record = summary;
            record.operatorId = operatorId;
            record.money = Payment{payment.unit.getRawValue() * static_cast<double>(operatorDemand.getRawValue())};
            metrics.record(record);
        }
    }
}

}
