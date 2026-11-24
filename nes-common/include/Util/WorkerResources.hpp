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

#include <compare>
#include <cstdint>
#include <ostream>
#include <string>
#include <Identifiers/NESStrongType.hpp>

namespace NES
{

/// Classification of a worker for the placement mechanism.
/// STABLE workers are owned by the platform and always available; TEMPORARY workers join on demand and
/// report a per-unit cost that the placement mechanism uses for its cost term.
enum class NodeKind : uint8_t
{
    STABLE,
    TEMPORARY
};

/// F_n / F_o: compute capacity. The unit is shared by nodes and operators; zero means "not set".
using ComputeCapacity = NESStrongType<uint64_t, struct ComputeCapacity_, 0, 1>;

/// M_n / M_o: memory capacity in bytes; zero means "not set".
using MemoryCapacity = NESStrongType<uint64_t, struct MemoryCapacity_, 0, 1>;

/// B(n, n'): directed-link bandwidth in the unit the topology declares. The paper models it as a positive integer.
using Bandwidth = NESStrongType<uint64_t, struct Bandwidth_, 0, 1>;

/// alpha: per-unit energy/cost coefficient of a TEMPORARY worker.
/// NESStrongType is not usable here: its comparison returns std::strong_ordering, while double requires
/// std::partial_ordering. This wrapper mirrors the NESStrongType API for that case.
class Coefficient
{
public:
    using Underlying = double;

    explicit constexpr Coefficient(double value) noexcept : value(value) { }

    [[nodiscard]] constexpr double getRawValue() const noexcept { return value; }

    [[nodiscard]] std::string toString() const { return std::to_string(value); }

    [[nodiscard]] friend constexpr bool operator==(const Coefficient& lhs, const Coefficient& rhs) noexcept
    {
        return lhs.value == rhs.value;
    }

    [[nodiscard]] friend constexpr std::partial_ordering operator<=>(const Coefficient& lhs, const Coefficient& rhs) noexcept
    {
        return lhs.value <=> rhs.value;
    }

    friend std::ostream& operator<<(std::ostream& os, const Coefficient& coefficient) { return os << coefficient.value; }

private:
    double value;
};

}
