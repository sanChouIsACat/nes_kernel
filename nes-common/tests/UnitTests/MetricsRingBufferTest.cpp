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

#include <chrono>
#include <cstdint>
#include <thread>

#include <Metrics/RingBuffer.hpp>

#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>

namespace NES
{
namespace
{

struct TestRecord
{
    uint64_t id = 0;
    uint64_t payload = 0;
};

}

class MetricsRingBufferTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("MetricsRingBufferTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("MetricsRingBufferTest test class SetUpTestCase.");
    }
};

TEST_F(MetricsRingBufferTest, PopsRecordsInPushOrder)
{
    Metrics::RingBuffer<TestRecord> buffer(8);
    for (uint64_t index = 0; index < 8; ++index)
    {
        ASSERT_TRUE(buffer.push(TestRecord{.id = index, .payload = index * 10}));
    }
    EXPECT_EQ(buffer.size(), 8U);

    for (uint64_t index = 0; index < 8; ++index)
    {
        TestRecord record;
        ASSERT_TRUE(buffer.tryPop(record));
        EXPECT_EQ(record.id, index);
        EXPECT_EQ(record.payload, index * 10);
    }

    TestRecord record;
    EXPECT_FALSE(buffer.tryPop(record));
    EXPECT_EQ(buffer.dropped(), 0U);
}

TEST_F(MetricsRingBufferTest, PopsNothingFromAnEmptyBuffer)
{
    Metrics::RingBuffer<TestRecord> buffer(4);
    TestRecord record;
    EXPECT_FALSE(buffer.tryPop(record));
    EXPECT_EQ(buffer.size(), 0U);
}

TEST_F(MetricsRingBufferTest, DropNewestKeepsTheOldestRecordsAndCountsTheDrops)
{
    Metrics::RingBuffer<TestRecord> buffer(4);

    /// The buffer holds four records, so the fifth and the sixth are dropped.
    for (uint64_t index = 0; index < 6; ++index)
    {
        const bool accepted = buffer.push(TestRecord{.id = index, .payload = index});
        EXPECT_EQ(accepted, index < 4);
    }
    EXPECT_EQ(buffer.dropped(), 2U);

    for (uint64_t index = 0; index < 4; ++index)
    {
        TestRecord record;
        ASSERT_TRUE(buffer.tryPop(record));
        EXPECT_EQ(record.id, index);
    }
    TestRecord record;
    EXPECT_FALSE(buffer.tryPop(record));
}

TEST_F(MetricsRingBufferTest, OverwriteOldestKeepsTheNewestRecordsAndCountsTheOverwrites)
{
    Metrics::RingBuffer<TestRecord> buffer(4, Metrics::OverflowPolicy::OVERWRITE_OLDEST);

    for (uint64_t index = 0; index < 6; ++index)
    {
        EXPECT_TRUE(buffer.push(TestRecord{.id = index, .payload = index}));
    }

    /// Records 0 and 1 were recycled by records 4 and 5.
    for (uint64_t index = 2; index < 6; ++index)
    {
        TestRecord record;
        ASSERT_TRUE(buffer.tryPop(record));
        EXPECT_EQ(record.id, index);
    }
    TestRecord record;
    EXPECT_FALSE(buffer.tryPop(record));
    EXPECT_EQ(buffer.overwritten(), 2U);
}

TEST_F(MetricsRingBufferTest, RoundsTheCapacityUpToTheNextPowerOfTwo)
{
    Metrics::RingBuffer<TestRecord> buffer(5);
    EXPECT_EQ(buffer.capacity(), 8U);

    Metrics::RingBuffer<TestRecord> tiny(1);
    EXPECT_EQ(tiny.capacity(), 2U);
}

TEST_F(MetricsRingBufferTest, ConcurrentProducerAndConsumerLoseNothing)
{
    constexpr uint64_t totalRecords = 200'000;
    Metrics::RingBuffer<TestRecord> buffer(1u << 18);

    std::thread producer(
        [&buffer]
        {
            for (uint64_t index = 0; index < totalRecords; ++index)
            {
                buffer.push(TestRecord{.id = index, .payload = index});
            }
        });

    uint64_t nextExpected = 0;
    bool orderIntact = true;
    TestRecord record;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (nextExpected < totalRecords and std::chrono::steady_clock::now() < deadline)
    {
        if (buffer.tryPop(record))
        {
            if (record.id != nextExpected)
            {
                orderIntact = false;
                break;
            }
            ++nextExpected;
        }
    }
    producer.join();

    EXPECT_TRUE(orderIntact);
    EXPECT_EQ(nextExpected, totalRecords);
    EXPECT_EQ(buffer.dropped(), 0U);
    EXPECT_EQ(buffer.overwritten(), 0U);
}

}
