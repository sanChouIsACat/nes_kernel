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

#include <cstdint>
#include <utility>

#include <Metrics/MetricsRecord.hpp>
#include <Metrics/MetricsTypes.hpp>
#include <Placement/PlacementInput.hpp>
#include <Plans/LogicalPlan.hpp>
#include <QueryId.hpp>

namespace NES
{

/// Number of distinct logical operators in the plan, i.e. the instance size the placement records carry.
Metrics::MetricOperatorCount countLogicalOperators(const LogicalPlan& plan);

/// Writes one placement phase record for `queryId`, filling the instance size from `input`. No-op when the metrics
/// pipeline is not running, so callers can call it unconditionally.
void recordPlacementPhase(
    const DistributedQueryId& queryId,
    const PlacementInput& input,
    Metrics::PlacementRecord::Phase phase,
    Metrics::MetricDurationNs durationNs,
    Metrics::MetricBidCount reruns = Metrics::MetricBidCount{0});

/// Writes a phase record for a step that has no `PlacementInput` (total placement time, decomposition).
void recordPlacementPhase(
    const DistributedQueryId& queryId,
    Metrics::PlacementRecord::Phase phase,
    Metrics::MetricDurationNs durationNs,
    Metrics::MetricOperatorCount opCount,
    Metrics::MetricWorkerCount nodeCount,
    Metrics::MetricWorkerCount tempNodeCount);

/// Writes the payment records of one placement run: one summary record per temporary worker plus one record per
/// claimed operator, whose share of the payment is `unit * F_o`. No-op when the metrics pipeline is not running.
void recordPayments(const DistributedQueryId& queryId, const PaymentLedger& payments, ComputeCapacity operatorDemand);

/// Forwards the algorithm's phase timings into the metrics pipeline for one query.
class RecordingPlacementObserver final : public PlacementPhaseObserver
{
public:
    explicit RecordingPlacementObserver(DistributedQueryId queryId) : queryId(std::move(queryId)) { }

    void onPhase(
        const PlacementInput& input,
        const Metrics::PlacementRecord::Phase phase,
        const Metrics::MetricDurationNs durationNs,
        const Metrics::MetricBidCount reruns) override
    {
        recordPlacementPhase(queryId, input, phase, durationNs, reruns);
    }

private:
    DistributedQueryId queryId;
};

}
