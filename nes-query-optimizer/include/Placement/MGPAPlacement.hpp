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

#include <utility>

#include <Placement/PlacementInput.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Util/Pointers.hpp>
#include <QueryOptimizerConfiguration.hpp>
#include <WorkerCatalog.hpp>

namespace NES
{

/// MGPA placement.
///
/// The algorithm is the pure function below. Its complete input is PlacementInput: the logical operator DAG
/// (OperatorGraph), the physical topology with its direct links (NodeTopology), the uniform operator demand
/// (OperatorDemand), beta and the hop-decay gamma. Its complete output is the paper's P: O -> N mapping
/// (OperatorPlacement).
///
/// It has two phases:
///  1. Baseline (paper Alg. 1): place operators on STABLE workers only, in reverse topological order, greedily by
///     the placement evaluation W, with backtracking when capacity or reachability cannot be satisfied. Sources and
///     sinks are pinned and never consume capacity.
///  2. MGPA (paper Alg. 2): visit TEMPORARY workers in a fixed order. For each temporary worker, compute the eligible
///     placement units (singleton operators and the whole preimage of a topologically equivalent stable worker),
///     compute each unit's migration delta, and solve the 0/1 knapsack over those atomic units.
///
/// The algorithm is deterministic: reverse topological order, temporary workers sorted by host, candidate workers
/// sorted by W with a host tie-break, eligible units sorted by their first operator, and the knapsack preferring
/// fewer occupied slots on equal value.
///
/// Scope notes: W uses beta * sum gamma^d(n,n') / (k + 1) minus the compute cost, i.e. locality is purely hop-based.
/// Reachability is the paper2 transitive closure L+, so a unit may be placed several hops away; QueryDecomposer turns
/// such an edge into the corresponding chain of network operators. The delta is evaluated against the current
/// placement exactly as in the paper (a myopic approximation), and payment/alpha reporting are outside this function.
[[nodiscard]] PlacementResult placeMGPA(const PlacementInput& input, PlacementPhaseObserver* observer = nullptr);

/// NES adapter: converts the logical plan and the worker catalog into PlacementInput, runs the pure algorithm, and
/// serializes the resulting mapping into PlacementTrait for the existing QueryDecomposer. Keeping the adapter thin is
/// what lets placeMGPA be tested and replaced without touching the rest of the optimizer.
class MGPAOperatorPlacer final
{
    SharedPtr<const WorkerCatalog> workerCatalog;
    QueryOptimizerConfiguration configuration;

public:
    MGPAOperatorPlacer(SharedPtr<const WorkerCatalog> workerCatalog, QueryOptimizerConfiguration configuration)
        : workerCatalog(std::move(workerCatalog)), configuration(std::move(configuration))
    {
    }

    /// Runs the paper's algorithm on the logical DAG and returns exactly which operator goes to which worker.
    [[nodiscard]] PlacementResult place(const LogicalPlan& logicalPlan, PlacementPhaseObserver* observer = nullptr) const;

    /// NES integration: writes the result of place() into PlacementTrait.
    PlacementResult apply(LogicalPlan& logicalPlan, PlacementPhaseObserver* observer = nullptr);

private:
    [[nodiscard]] PlacementInput buildInput(const LogicalPlan& logicalPlan) const;
};

}
