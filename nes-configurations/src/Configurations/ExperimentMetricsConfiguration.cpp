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

#include <Configurations/ExperimentMetricsConfiguration.hpp>

#include <cstdint>
#include <string>
#include <utility>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>

namespace NES
{

namespace
{

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<bool> ENABLED{Identifier::parse("enabled"), "Enable the experiment metrics pipeline.", false};
const ConfigField<std::string> SPOOL_DIRECTORY{
    Identifier::parse("spool_directory"),
    "Directory the metrics sidecar appends its JSONL files to.",
    std::string{"/var/log/nes-experiments"}};
const ConfigField<std::string> NODE_ID{
    Identifier::parse("node_id"), "Name of this process in the metrics records; also the sub-directory of the spool.", std::string{"node"}};
const ConfigField<int64_t> NODE_ORDINAL{
    Identifier::parse("node_ordinal"),
    "Numeric node id written into the records.",
    [](const ConfigLiteral& literal) { return tryGetOr<int64_t>(literal, expectedType<int64_t>()); },
    int64_t{0},
    std::string{"0"}};
const ConfigField<int64_t> DRAIN_INTERVAL_MS{
    Identifier::parse("drain_interval_ms"),
    "How often the sidecar drains the ring buffers, in milliseconds.",
    [](const ConfigLiteral& literal) { return tryGetOr<int64_t>(literal, expectedType<int64_t>()); },
    int64_t{10},
    std::string{"10"}};
/// NOLINTEND(bugprone-throwing-static-initialization)

}

Schema<QualifiedErasedConfigField, Ordered> ExperimentMetricsConfiguration::getConfigSchema()
{
    return createConfigSchema(Identifier::parse("experiment_metrics"), ENABLED, SPOOL_DIRECTORY, NODE_ID, NODE_ORDINAL, DRAIN_INTERVAL_MS);
}

ExperimentMetricsConfiguration ExperimentMetricsConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {
        config.get(ENABLED),
        config.get(SPOOL_DIRECTORY),
        config.get(NODE_ID),
        static_cast<uint64_t>(config.get(NODE_ORDINAL)),
        static_cast<uint64_t>(config.get(DRAIN_INTERVAL_MS))};
}

}
