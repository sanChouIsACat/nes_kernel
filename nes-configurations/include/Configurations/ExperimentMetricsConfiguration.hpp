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
#include <string>
#include <utility>

#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>

namespace NES
{

/// Configuration of the experiment metrics pipeline. The hot path writes fixed-size records into per-thread ring
/// buffers; one sidecar thread stamps them and appends them to fixed files under `spool_directory/node_id/`.
struct ExperimentMetricsConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    ExperimentMetricsConfiguration() = delete;

    ExperimentMetricsConfiguration(
        const bool enabled, std::string spoolDirectory, std::string nodeId, const uint64_t nodeOrdinal, const uint64_t drainIntervalMs)
        : enabled(enabled)
        , spoolDirectory(std::move(spoolDirectory))
        , nodeId(std::move(nodeId))
        , nodeOrdinal(nodeOrdinal)
        , drainIntervalMs(drainIntervalMs)
    {
    }

    static ExperimentMetricsConfiguration fromConfig(const InstantiatedConfig& config);

    /// When false, every record call is a single atomic load and returns.
    bool enabled = false;
    /// Directory the sidecar appends its JSONL files to.
    std::string spoolDirectory;
    /// Sub-directory under the spool directory, and the process's name in the records.
    std::string nodeId;
    /// Numeric node id written into the records.
    uint64_t nodeOrdinal = 0;
    /// How often the sidecar drains the ring buffers.
    uint64_t drainIntervalMs = 10;
};

}
