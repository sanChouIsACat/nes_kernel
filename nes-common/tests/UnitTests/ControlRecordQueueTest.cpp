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

#include <variant>
#include <vector>

#include <Metrics/ControlRecordQueue.hpp>
#include <Metrics/MetricsRecord.hpp>

#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>

namespace NES
{

class ControlRecordQueueTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("ControlRecordQueueTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("ControlRecordQueueTest test class SetUpTestCase.");
    }
};

TEST_F(ControlRecordQueueTest, KeepsEveryRecordInOrder)
{
    Metrics::ControlRecordQueue queue;
    queue.push(Metrics::NodeRecord{});
    queue.push(Metrics::PipelineRecord{});
    queue.push(Metrics::PlacementRecord{});
    queue.push(Metrics::PaymentRecord{});
    EXPECT_EQ(queue.size(), 4U);

    std::vector<Metrics::ControlRecord> drained;
    queue.drainInto(drained);

    ASSERT_EQ(drained.size(), 4U);
    EXPECT_TRUE(std::holds_alternative<Metrics::NodeRecord>(drained[0]));
    EXPECT_TRUE(std::holds_alternative<Metrics::PipelineRecord>(drained[1]));
    EXPECT_TRUE(std::holds_alternative<Metrics::PlacementRecord>(drained[2]));
    EXPECT_TRUE(std::holds_alternative<Metrics::PaymentRecord>(drained[3]));
    EXPECT_EQ(queue.size(), 0U);
}

TEST_F(ControlRecordQueueTest, DrainsIntoANonEmptySinkAppendingToIt)
{
    Metrics::ControlRecordQueue queue;
    queue.push(Metrics::NodeRecord{});

    std::vector<Metrics::ControlRecord> drained{Metrics::PlacementRecord{}};
    queue.drainInto(drained);

    EXPECT_EQ(drained.size(), 2U);
    EXPECT_EQ(queue.size(), 0U);
}

TEST_F(ControlRecordQueueTest, IsEmptyAfterDrainingTwice)
{
    Metrics::ControlRecordQueue queue;
    queue.push(Metrics::PaymentRecord{});

    std::vector<Metrics::ControlRecord> first;
    queue.drainInto(first);
    std::vector<Metrics::ControlRecord> second;
    queue.drainInto(second);

    EXPECT_EQ(first.size(), 1U);
    EXPECT_TRUE(second.empty());
}

}
