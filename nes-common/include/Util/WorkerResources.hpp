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

/// Strong wrapper for floating-point domain values. NESStrongType cannot be used for double because its
/// comparison returns std::strong_ordering while double requires std::partial_ordering.
template <typename Tag>
class StrongDoubleType
{
public:
    using Underlying = double;

    explicit constexpr StrongDoubleType(double value) noexcept : value(value) { }

    [[nodiscard]] constexpr double getRawValue() const noexcept { return value; }

    [[nodiscard]] std::string toString() const { return std::to_string(value); }

    [[nodiscard]] friend constexpr bool operator==(const StrongDoubleType& lhs, const StrongDoubleType& rhs) noexcept
    {
        return lhs.value == rhs.value;
    }

    [[nodiscard]] friend constexpr std::partial_ordering operator<=>(const StrongDoubleType& lhs, const StrongDoubleType& rhs) noexcept
    {
        return lhs.value <=> rhs.value;
    }

    friend constexpr StrongDoubleType operator+(StrongDoubleType lhs, StrongDoubleType rhs)
    {
        return StrongDoubleType{lhs.value + rhs.value};
    }

    friend constexpr StrongDoubleType operator-(StrongDoubleType lhs, StrongDoubleType rhs)
    {
        return StrongDoubleType{lhs.value - rhs.value};
    }

    friend constexpr StrongDoubleType operator*(StrongDoubleType lhs, StrongDoubleType rhs)
    {
        return StrongDoubleType{lhs.value * rhs.value};
    }

    friend constexpr StrongDoubleType operator/(StrongDoubleType lhs, StrongDoubleType rhs)
    {
        return StrongDoubleType{lhs.value / rhs.value};
    }

    friend constexpr StrongDoubleType operator*(StrongDoubleType lhs, double rhs) { return StrongDoubleType{lhs.value * rhs}; }

    friend constexpr StrongDoubleType operator*(double lhs, StrongDoubleType rhs) { return StrongDoubleType{lhs * rhs.value}; }

    friend constexpr StrongDoubleType operator/(StrongDoubleType lhs, double rhs) { return StrongDoubleType{lhs.value / rhs}; }

    friend constexpr StrongDoubleType operator-(StrongDoubleType value) { return StrongDoubleType{-value.value}; }

    constexpr StrongDoubleType& operator+=(StrongDoubleType rhs)
    {
        value += rhs.value;
        return *this;
    }

    constexpr StrongDoubleType& operator-=(StrongDoubleType rhs)
    {
        value -= rhs.value;
        return *this;
    }

    constexpr StrongDoubleType& operator*=(double rhs)
    {
        value *= rhs;
        return *this;
    }

    constexpr StrongDoubleType& operator/=(double rhs)
    {
        value /= rhs;
        return *this;
    }

    friend std::ostream& operator<<(std::ostream& os, const StrongDoubleType& strongDouble) { return os << strongDouble.value; }

private:
    double value;
};

/// alpha: per-unit energy/cost coefficient of a TEMPORARY worker.
using Coefficient = StrongDoubleType<struct Coefficient_>;

/// A value in [0, 1], used for beta and for the normalized locality weight g.
using Weight = StrongDoubleType<struct Weight_>;

/// The value of the placement evaluation W and of a migration delta.
using PlacementScore = StrongDoubleType<struct PlacementScore_>;

/// Total critical-value payment t_i of a temporary worker.
using Payment = StrongDoubleType<struct Payment_>;

/// Per-compute-unit reward r_i = t_i / X_i of a temporary worker.
using UnitReward = StrongDoubleType<struct UnitReward_>;
}
