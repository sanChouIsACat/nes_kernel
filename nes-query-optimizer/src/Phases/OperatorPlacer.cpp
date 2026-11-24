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

#include <Phases/OperatorPlacer.hpp>

#include <algorithm>
#include <memory>
#include <unordered_set>

#include <Metrics/Metrics.hpp>
#include <Placement/BottomUpPlacement.hpp>
#include <Placement/MGPAPlacement.hpp>
#include <Placement/PlacementMetrics.hpp>
#include <Placement/QueryDecomposition.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Util/Pointers.hpp>
#include <DistributedLogicalPlan.hpp>

namespace NES
{
namespace
{

}

OperatorPlacementResult OperatorPlacer::placeWithPayments(LogicalPlan plan, std::optional<DistributedQueryId> queryId) const
{
    const auto metricsEnabled = queryId.has_value() and Metrics::MetricsPipeline::instance().running();
    Metrics::MetricOperatorCount opCount{Metrics::MetricOperatorCount{0}};
    Metrics::MetricWorkerCount nodeCount{Metrics::MetricWorkerCount{0}};
    Metrics::MetricWorkerCount temporaryNodeCount{Metrics::MetricWorkerCount{0}};
    if (metricsEnabled)
    {
        opCount = countLogicalOperators(plan);
        const auto workers = workerCatalog->getAllWorkers();
        nodeCount = Metrics::MetricWorkerCount{static_cast<uint32_t>(workers.size())};
        temporaryNodeCount = Metrics::MetricWorkerCount{static_cast<uint32_t>(
            std::ranges::count_if(workers, [](const WorkerConfig& worker) { return worker.kind == NodeKind::TEMPORARY; }))};
    }

    std::unique_ptr<RecordingPlacementObserver> observer;
    if (metricsEnabled)
    {
        observer = std::make_unique<RecordingPlacementObserver>(*queryId);
    }

    const auto placementStart = Metrics::steadyNowNs();
    PaymentLedger payments;
    switch (defaultQueryOptimization.placementStrategy)
    {
        case OperatorPlacementStrategy::DISTANCE_ILP:
            BottomUpOperatorPlacer(copyPtr(workerCatalog)).apply(plan);
            break;
        case OperatorPlacementStrategy::MGPA:
            payments = MGPAOperatorPlacer(copyPtr(workerCatalog), defaultQueryOptimization).apply(plan, observer.get()).payments;
            break;
    }
    const auto placementNs = Metrics::MetricDurationNs{Metrics::steadyNowNs().getRawValue() - placementStart.getRawValue()};

    const auto decomposeStart = Metrics::steadyNowNs();
    auto distributedPlan = QueryDecomposer(copyPtr(workerCatalog), copyPtr(sourceCatalog), copyPtr(sinkCatalog))
                               .decompose(plan, defaultQueryOptimization.network);
    const auto decomposeNs = Metrics::MetricDurationNs{Metrics::steadyNowNs().getRawValue() - decomposeStart.getRawValue()};

    if (metricsEnabled)
    {
        recordPlacementPhase(
            *queryId,
            Metrics::PlacementRecord::Phase::TOTAL,
            Metrics::MetricDurationNs{placementNs.getRawValue() + decomposeNs.getRawValue()},
            opCount,
            nodeCount,
            temporaryNodeCount);
        recordPlacementPhase(*queryId, Metrics::PlacementRecord::Phase::DECOMPOSE, decomposeNs, opCount, nodeCount, temporaryNodeCount);
        recordPayments(*queryId, payments, defaultQueryOptimization.operatorComputeDemand);
    }
    return OperatorPlacementResult{std::move(distributedPlan), std::move(payments)};
}

DistributedLogicalPlan OperatorPlacer::place(LogicalPlan plan) const
{
    return placeWithPayments(std::move(plan)).plan;
}
}
