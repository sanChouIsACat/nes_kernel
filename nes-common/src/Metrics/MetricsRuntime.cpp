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

#include <Metrics/MetricsRuntime.hpp>

#include <Metrics/Metrics.hpp>
#include <Metrics/MetricsRecord.hpp>

namespace NES::Metrics
{

void MetricsRuntime::start(const MetricsConfig& config, NodeRecord node)
{
    if (not config.enabled)
    {
        return;
    }

    auto& metrics = MetricsPipeline::instance();
    metrics.start(config);
    node.nodeId = config.nodeOrdinal;
    node.timeNs = steadyNowNs();
    metrics.record(node);
}

void MetricsRuntime::stop()
{
    MetricsPipeline::instance().stop();
}

}
