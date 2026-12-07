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

#include <QueryOptimizerConfiguration.hpp>

#include <expected>
#include <string>
#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Enums/EnumWrapper.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Variant.hpp>
#include <Util/WorkerResources.hpp>
#include <ErrorHandling.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>

namespace NES
{

namespace
{

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<StreamJoinStrategy> JOIN_STRATEGY{
    Identifier::parse("join_strategy"),
    "Join Strategy"
    "[NESTED_LOOP_JOIN|HASH_JOIN|OPTIMIZER_CHOOSES].",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<StreamJoinStrategy, Exception>
                {
                    if (const auto parsed = EnumWrapper{value}.asEnum<StreamJoinStrategy>())
                    {
                        return *parsed;
                    }
                    return std::unexpected{InvalidConfigParameter(
                        "Invalid join strategy, must be NESTED_LOOP_JOIN, HASH_JOIN or OPTIMIZER_CHOOSES: {}", value)};
                });
    },
    StreamJoinStrategy::OPTIMIZER_CHOOSES,
    "OPTIMIZER_CHOOSES"};

const ConfigField<OperatorPlacementStrategy> PLACEMENT_STRATEGY{
    Identifier::parse("placement_strategy"),
    "Operator placement strategy [DISTANCE_ILP|MGPA].",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<OperatorPlacementStrategy, Exception>
                {
                    if (const auto parsed = EnumWrapper{value}.asEnum<OperatorPlacementStrategy>())
                    {
                        return *parsed;
                    }
                    return std::unexpected{InvalidConfigParameter("Invalid placement strategy, must be DISTANCE_ILP or MGPA: {}", value)};
                });
    },
    OperatorPlacementStrategy::DISTANCE_ILP,
    "DISTANCE_ILP"};

const ConfigField<Weight> BETA{
    Identifier::parse("beta"),
    "Weight between locality and compute cost in the placement evaluation. Must be in [0, 1].",
    [](const ConfigLiteral& literal)
    {
        return tryGetDoubleOrInt(literal, expectedType<double>())
            .and_then(
                [](double value) -> std::expected<Weight, Exception>
                {
                    if (value < 0.0 || value > 1.0)
                    {
                        return std::unexpected{InvalidConfigParameter("beta must be in [0, 1]: {}", value)};
                    }
                    return Weight{value};
                });
    },
    Weight{0.5},
    "0.5"};

const ConfigField<Weight> HOP_DECAY{
    Identifier::parse("hop_decay"),
    "Decay factor gamma of the hop-based locality weight gamma^d(n,n'). Must be in (0, 1].",
    [](const ConfigLiteral& literal)
    {
        return tryGetDoubleOrInt(literal, expectedType<double>())
            .and_then(
                [](double value) -> std::expected<Weight, Exception>
                {
                    if (value <= 0.0 || value > 1.0)
                    {
                        return std::unexpected{InvalidConfigParameter("hop_decay must be in (0, 1]: {}", value)};
                    }
                    return Weight{value};
                });
    },
    Weight{0.5},
    "0.5"};

const ConfigField<ComputeCapacity> OPERATOR_COMPUTE_DEMAND{
    Identifier::parse("operator_compute_demand"),
    "Uniform compute demand F_o of every operator.",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<int64_t>(literal, expectedType<uint64_t>())
            .and_then(narrowConfigValue<int64_t, uint64_t>)
            .and_then([](uint64_t value) -> std::expected<ComputeCapacity, Exception> { return ComputeCapacity{value}; });
    },
    ComputeCapacity{1},
    "1"};

const ConfigField<Coefficient> ALPHA_BAR{
    Identifier::parse("alpha_bar"),
    "Upper bound of the critical-value bid grid. Must be non-negative.",
    [](const ConfigLiteral& literal)
    {
        return tryGetDoubleOrInt(literal, expectedType<double>())
            .and_then(
                [](double value) -> std::expected<Coefficient, Exception>
                {
                    if (value < 0.0)
                    {
                        return std::unexpected{InvalidConfigParameter("alpha_bar must be non-negative: {}", value)};
                    }
                    return Coefficient{value};
                });
    },
    Coefficient{1.0},
    "1.0"};

const ConfigField<Coefficient> BID_STEP{
    Identifier::parse("bid_step"),
    "Step of the critical-value bid grid. Must be positive.",
    [](const ConfigLiteral& literal)
    {
        return tryGetDoubleOrInt(literal, expectedType<double>())
            .and_then(
                [](double value) -> std::expected<Coefficient, Exception>
                {
                    if (value <= 0.0)
                    {
                        return std::unexpected{InvalidConfigParameter("bid_step must be positive: {}", value)};
                    }
                    return Coefficient{value};
                });
    },
    Coefficient{0.1},
    "0.1"};

const ConfigField<MemoryCapacity> OPERATOR_MEMORY_DEMAND{
    Identifier::parse("operator_memory_demand"),
    "Uniform memory demand M_o of every operator in bytes. Zero means no memory demand.",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<int64_t>(literal, expectedType<uint64_t>())
            .and_then(narrowConfigValue<int64_t, uint64_t>)
            .and_then([](uint64_t value) -> std::expected<MemoryCapacity, Exception> { return MemoryCapacity{value}; });
    },
    MemoryCapacity{0},
    "0"};
/// NOLINTEND(bugprone-throwing-static-initialization)

}

Schema<QualifiedErasedConfigField, Ordered> QueryOptimizerConfiguration::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("optimizer"),
        JOIN_STRATEGY,
        PLACEMENT_STRATEGY,
        BETA,
        HOP_DECAY,
        OPERATOR_COMPUTE_DEMAND,
        OPERATOR_MEMORY_DEMAND,
        ALPHA_BAR,
        BID_STEP,
        QueryOptimizerNetworkConfiguration::getConfigSchema(),
        ExperimentMetricsConfiguration::getConfigSchema());
}

QueryOptimizerConfiguration QueryOptimizerConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {
        config.get(JOIN_STRATEGY),
        config.get(PLACEMENT_STRATEGY),
        config.get(BETA),
        config.get(HOP_DECAY),
        config.get(OPERATOR_COMPUTE_DEMAND),
        config.get(OPERATOR_MEMORY_DEMAND),
        config.get(ALPHA_BAR),
        config.get(BID_STEP),
        QueryOptimizerNetworkConfiguration::fromConfig(config),
        ExperimentMetricsConfiguration::fromConfig(config)};
}

}
