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

#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <gtest/gtest.h>
#include <QueryOptimizerConfiguration.hpp>

#include <string>
#include <utility>

namespace NES
{
namespace
{

LiteralConfigValue literalValue(const std::string& name, ConfigLiteral value)
{
    return LiteralConfigValue{QualifiedIdentifier::parse(name), std::move(value)};
}

}

TEST(QueryOptimizerConfigurationTest, DefaultsHopDecayToHalf)
{
    const auto configuration = resolveConfiguration<QueryOptimizerConfiguration>(Schema<LiteralConfigValue, Ordered>{});
    ASSERT_TRUE(configuration.has_value());
    EXPECT_DOUBLE_EQ(configuration->hopDecay.getRawValue(), 0.5);
}

TEST(QueryOptimizerConfigurationTest, ParsesHopDecay)
{
    const Schema<LiteralConfigValue, Ordered> passed{literalValue("optimizer.hop_decay", ConfigLiteral{0.25})};
    const auto configuration = resolveConfiguration<QueryOptimizerConfiguration>(passed);
    ASSERT_TRUE(configuration.has_value());
    EXPECT_DOUBLE_EQ(configuration->hopDecay.getRawValue(), 0.25);
}

/// gamma = 0 would make every cross-worker hop free; it must be rejected instead of silently flattening W.
TEST(QueryOptimizerConfigurationTest, RejectsZeroHopDecay)
{
    const Schema<LiteralConfigValue, Ordered> passed{literalValue("optimizer.hop_decay", ConfigLiteral{0.0})};
    EXPECT_FALSE(resolveConfiguration<QueryOptimizerConfiguration>(passed).has_value());
}

/// A decay above 1 would reward longer paths; it must be rejected.
TEST(QueryOptimizerConfigurationTest, RejectsHopDecayAboveOne)
{
    const Schema<LiteralConfigValue, Ordered> passed{literalValue("optimizer.hop_decay", ConfigLiteral{1.5})};
    EXPECT_FALSE(resolveConfiguration<QueryOptimizerConfiguration>(passed).has_value());
}

}
