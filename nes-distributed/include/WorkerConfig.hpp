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

#include <cstddef>
#include <cstdint>
#include <map>
#include <string>
#include <variant>
#include <vector>
#include <Configurations/ConfigLiteral.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/WorkerResources.hpp>

namespace NES
{

namespace CapacityKind
{
struct Unlimited
{
};

struct Limited
{
    size_t value;
};
}

using Capacity = std::variant<CapacityKind::Unlimited, CapacityKind::Limited>;

struct WorkerConfig
{
    Host host; /// gRPC management endpoint, used as primary worker identity
    std::string dataAddress; /// Data-plane address for network sources/sinks (set via --data_address)
    Capacity maxOperators;
    std::vector<Host> downstream;
    /// Worker config literals from the topology file. They are merged with the CLI literals
    /// (CLI wins) and resolved against SingleNodeWorkerConfiguration's declared schema when the
    /// worker is instantiated.
    Schema<LiteralConfigValue, Ordered> config;

    /// Placement mechanism fields. They default so that existing aggregate initializations keep working.
    /// STABLE workers are owned by the platform; TEMPORARY workers join on demand and report a cost.
    NodeKind kind = NodeKind::STABLE;
    /// F_n: compute capacity in the same unit as the operator cost model's F_o. Zero means "not set".
    ComputeCapacity computeCapacity{0};
    /// M_n: memory capacity in bytes. Zero means "not set".
    MemoryCapacity memoryCapacity{0};
    /// alpha: per-unit energy/cost coefficient of a TEMPORARY worker.
    Coefficient energyCoefficient{0.0};
    /// B(n, n'): bandwidth per outgoing topology edge, keyed by the downstream host.
    std::map<Host, Bandwidth> downstreamBandwidth;
};

}
