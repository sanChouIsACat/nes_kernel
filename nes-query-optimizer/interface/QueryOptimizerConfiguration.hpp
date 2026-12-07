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
#include <Configurations/ConfigField.hpp>
#include <Configurations/ExperimentMetricsConfiguration.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/WorkerResources.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>

#include <string>
#include <utility>

namespace NES
{

enum class StreamJoinStrategy : uint8_t
{
    NESTED_LOOP_JOIN,
    HASH_JOIN,
    OPTIMIZER_CHOOSES
};

enum class OperatorPlacementStrategy : uint8_t
{
    DISTANCE_ILP,
    MGPA
};

struct QueryOptimizerConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    QueryOptimizerConfiguration() = delete;

    QueryOptimizerConfiguration(
        StreamJoinStrategy joinStrategy,
        OperatorPlacementStrategy placementStrategy,
        Weight beta,
        Weight hopDecay,
        ComputeCapacity operatorComputeDemand,
        MemoryCapacity operatorMemoryDemand,
        Coefficient alphaBar,
        Coefficient bidStep,
        QueryOptimizerNetworkConfiguration network,
        ExperimentMetricsConfiguration experimentMetrics
        = ExperimentMetricsConfiguration{false, std::string{"/var/log/nes-experiments"}, std::string{"coordinator"}, 0, 10})
        : joinStrategy(joinStrategy)
        , placementStrategy(placementStrategy)
        , beta(beta)
        , hopDecay(hopDecay)
        , operatorComputeDemand(operatorComputeDemand)
        , operatorMemoryDemand(operatorMemoryDemand)
        , alphaBar(alphaBar)
        , bidStep(bidStep)
        , network(network)
        , experimentMetrics(std::move(experimentMetrics))
    {
    }

    StreamJoinStrategy joinStrategy;
    OperatorPlacementStrategy placementStrategy;

    /// Weight between locality (beta) and compute cost (1 - beta) in the placement evaluation.
    Weight beta;

    /// Decay factor gamma in the hop-based locality weight gamma^d(n,n'). Must be in (0, 1].
    Weight hopDecay;

    /// Uniform compute demand F_o and memory demand M_o of every operator placed by the optimizer.
    ComputeCapacity operatorComputeDemand;
    MemoryCapacity operatorMemoryDemand;

    /// Critical-value payment grid: bids are {0, bidStep, ..., alphaBar}. alphaBar must be non-negative and bidStep
    /// must be positive.
    Coefficient alphaBar;
    Coefficient bidStep;

    QueryOptimizerNetworkConfiguration network;

    /// Experiment metrics pipeline: placement and payment records spooled for LogTail.
    ExperimentMetricsConfiguration experimentMetrics;

    static QueryOptimizerConfiguration fromConfig(const InstantiatedConfig& config);
};

}
