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

#include <Util/WorkerResources.hpp>
#include <yaml-cpp/exceptions.h>
#include <yaml-cpp/yaml.h>

/// Coefficient mirrors NESStrongType but is not a NESStrongType, so it needs its own YAML as_if.
namespace YAML
{
template <>
struct as_if<NES::Coefficient, void>
{
    explicit as_if(const Node& node_) : node(node_) { }

    const Node& node;

    NES::Coefficient operator()() const
    {
        if (node.m_pNode == nullptr)
        {
            throw TypedBadConversion<double>(node.Mark());
        }

        return NES::Coefficient{node.as<double>()};
    }
};
}
