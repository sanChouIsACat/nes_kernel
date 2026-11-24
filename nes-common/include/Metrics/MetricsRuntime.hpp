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

#include <Metrics/Metrics.hpp>
#include <Metrics/MetricsRecord.hpp>

namespace NES::Metrics
{

/// Process-level lifecycle of the metrics pipeline: start it from configuration, emit the node record, stop it again.
class MetricsRuntime
{
public:
    /// Starts the pipeline and writes one node record for this process. No-op when the configuration is disabled.
    static void start(const MetricsConfig& config, NodeRecord node);

    /// Stops the sidecar and flushes whatever is still buffered. Safe to call when never started.
    static void stop();
};

}
