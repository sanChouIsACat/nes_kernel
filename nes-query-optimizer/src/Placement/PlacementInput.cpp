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

#include <Placement/PlacementInput.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <queue>
#include <span>
#include <unordered_map>
#include <utility>
#include <vector>

namespace NES
{

void OperatorGraph::addOperator(OperatorId id)
{
    if (std::ranges::find(operatorIds, id) != operatorIds.end())
    {
        return;
    }
    operatorIds.push_back(id);
    consumers[id];
    producers[id];
}

void OperatorGraph::addEdge(const PlacementEdge& edge)
{
    consumers[edge.producer].push_back(edge.consumer);
    producers[edge.consumer].push_back(edge.producer);
}

void OperatorGraph::pin(OperatorId id, Host host)
{
    pinned.insert_or_assign(id, std::move(host));
}

std::span<const OperatorId> OperatorGraph::operators() const
{
    return operatorIds;
}

std::span<const OperatorId> OperatorGraph::consumersOf(OperatorId id) const
{
    if (const auto it = consumers.find(id); it != consumers.end())
    {
        return it->second;
    }
    return {};
}

std::span<const OperatorId> OperatorGraph::producersOf(OperatorId id) const
{
    if (const auto it = producers.find(id); it != producers.end())
    {
        return it->second;
    }
    return {};
}

bool OperatorGraph::contains(OperatorId id) const
{
    return std::ranges::find(operatorIds, id) != operatorIds.end();
}

bool OperatorGraph::isPinned(OperatorId id) const
{
    return pinned.contains(id);
}

std::optional<Host> OperatorGraph::pinnedHostOf(OperatorId id) const
{
    if (const auto it = pinned.find(id); it != pinned.end())
    {
        return it->second;
    }
    return std::nullopt;
}

void NodeTopology::addNode(PlacementNode node)
{
    index.emplace(node.host, nodeList.size());
    nodeList.push_back(std::move(node));
}

void NodeTopology::addLink(PlacementLink link)
{
    auto& downstream = downstreamNeighbours[link.from];
    if (std::ranges::find(downstream, link.to) == downstream.end())
    {
        downstream.push_back(link.to);
    }
    auto& upstream = upstreamNeighbours[link.to];
    if (std::ranges::find(upstream, link.from) == upstream.end())
    {
        upstream.push_back(link.from);
    }
    bandwidth.insert_or_assign(LinkKey{link.from, link.to}, link.bandwidth);
    linkList.push_back(std::move(link));
}

std::span<const PlacementNode> NodeTopology::nodes() const
{
    return nodeList;
}

std::span<const PlacementLink> NodeTopology::links() const
{
    return linkList;
}

const PlacementNode& NodeTopology::node(Host host) const
{
    return nodeList.at(index.at(host));
}

bool NodeTopology::contains(Host host) const
{
    return index.contains(host);
}

bool NodeTopology::hasDirectLink(Host from, Host to) const
{
    return bandwidth.contains(LinkKey{from, to});
}

Bandwidth NodeTopology::bandwidthOf(Host from, Host to) const
{
    if (const auto it = bandwidth.find(LinkKey{from, to}); it != bandwidth.end())
    {
        return it->second;
    }
    return Bandwidth{0};
}

std::vector<Host> NodeTopology::downstreamOf(const Host& host) const
{
    const auto it = downstreamNeighbours.find(host);
    if (it == downstreamNeighbours.end())
    {
        return {};
    }
    auto neighbours = it->second;
    std::ranges::sort(neighbours);
    const auto duplicateRange = std::ranges::unique(neighbours);
    neighbours.erase(duplicateRange.begin(), duplicateRange.end());
    return neighbours;
}

std::vector<Host> NodeTopology::upstreamOf(const Host& host) const
{
    const auto it = upstreamNeighbours.find(host);
    if (it == upstreamNeighbours.end())
    {
        return {};
    }
    auto neighbours = it->second;
    std::ranges::sort(neighbours);
    const auto duplicateRange = std::ranges::unique(neighbours);
    neighbours.erase(duplicateRange.begin(), duplicateRange.end());
    return neighbours;
}

bool NodeTopology::hasPath(const Host& from, const Host& target) const
{
    return hopDistance(from, target).has_value();
}

std::optional<uint32_t> NodeTopology::hopDistance(const Host& from, const Host& target) const
{
    if (!contains(from) || !contains(target))
    {
        return std::nullopt;
    }
    if (from == target)
    {
        return uint32_t{0};
    }

    std::unordered_map<Host, uint32_t> distance;
    std::queue<Host> queue;
    distance.emplace(from, 0);
    queue.push(from);
    while (!queue.empty())
    {
        const auto current = queue.front();
        queue.pop();
        const auto nextDistance = distance.at(current) + 1;
        const auto it = downstreamNeighbours.find(current);
        if (it == downstreamNeighbours.end())
        {
            continue;
        }
        for (const auto& next : it->second)
        {
            if (!contains(next))
            {
                continue;
            }
            if (next == target)
            {
                return nextDistance;
            }
            if (distance.contains(next))
            {
                continue;
            }
            distance.emplace(next, nextDistance);
            queue.push(next);
        }
    }
    return std::nullopt;
}

bool NodeTopology::topologicallyEquivalent(const Host& lhs, const Host& rhs) const
{
    if (!contains(lhs) || !contains(rhs))
    {
        return false;
    }
    if (lhs == rhs)
    {
        return true;
    }
    return downstreamOf(lhs) == downstreamOf(rhs) && upstreamOf(lhs) == upstreamOf(rhs);
}

void OperatorPlacement::assign(OperatorId id, Host host)
{
    placements.insert_or_assign(id, std::move(host));
}

void OperatorPlacement::remove(OperatorId id)
{
    placements.erase(id);
}

bool OperatorPlacement::contains(OperatorId id) const
{
    return placements.contains(id);
}

Host OperatorPlacement::at(OperatorId id) const
{
    return placements.at(id);
}

std::optional<Host> OperatorPlacement::nodeOf(OperatorId id) const
{
    if (const auto it = placements.find(id); it != placements.end())
    {
        return it->second;
    }
    return std::nullopt;
}

size_t OperatorPlacement::size() const
{
    return placements.size();
}

void PaymentLedger::record(NodePayment payment)
{
    paymentList.push_back(std::move(payment));
}

std::span<const NodePayment> PaymentLedger::payments() const
{
    return paymentList;
}

bool PaymentLedger::empty() const
{
    return paymentList.empty();
}

size_t PaymentLedger::size() const
{
    return paymentList.size();
}

}
