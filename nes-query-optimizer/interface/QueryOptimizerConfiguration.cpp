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
#include <ErrorHandling.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>
#include <Util/WorkerResources.hpp>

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
        OPERATOR_COMPUTE_DEMAND,
        OPERATOR_MEMORY_DEMAND,
        QueryOptimizerNetworkConfiguration::getConfigSchema());
}

QueryOptimizerConfiguration QueryOptimizerConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {
        config.get(JOIN_STRATEGY),
        QueryOptimizerNetworkConfiguration::fromConfig(config),
        config.get(OPERATOR_COMPUTE_DEMAND),
        config.get(OPERATOR_MEMORY_DEMAND)};
}

}
