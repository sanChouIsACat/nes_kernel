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

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <type_traits>

namespace NES::Metrics
{

/// What a ring does when the consumer falls behind.
enum class OverflowPolicy : uint8_t
{
    DROP_NEWEST = 0,
    OVERWRITE_OLDEST = 1
};

/// A fixed-capacity single-producer / single-consumer ring of trivially copyable records.
///
/// The producer only ever writes into the slot at `writePos` and then publishes it with `writePos`; the consumer only
/// ever reads slots below `writePos`. Each slot carries a sequence number, which lets the consumer notice that a slot
/// it was about to read has been recycled. This is what makes the ring reusable without locks and without the
/// consumer ever blocking the producer.
///
/// Two overflow behaviours are available:
///  - `DROP_NEWEST` (default): when the consumer falls behind, the new record is dropped and counted. This never
///    touches a slot the consumer might read, so it is free of data races.
///  - `OVERWRITE_OLDEST`: the producer keeps writing; the consumer skips the records that were recycled. The counters
///    make the loss visible. Reach for it only when the newest samples matter more than the oldest ones.
///
/// The producer and the consumer must be two distinct threads (or one thread for tests).
template <typename T>
class RingBuffer
{
    static_assert(std::is_trivially_copyable_v<T>, "RingBuffer records must be trivially copyable");

public:
    /// `requestedCapacity` is rounded up to the next power of two and must be at least two.
    explicit RingBuffer(size_t requestedCapacity, OverflowPolicy policy = OverflowPolicy::DROP_NEWEST)
        : slotMask(roundUpToPowerOfTwo(requestedCapacity) - 1), overflowPolicy(policy), slots(std::make_unique<Slot[]>(slotMask + 1))
    {
    }

    RingBuffer(const RingBuffer&) = delete;
    RingBuffer& operator=(const RingBuffer&) = delete;
    RingBuffer(RingBuffer&&) = delete;
    RingBuffer& operator=(RingBuffer&&) = delete;
    ~RingBuffer() = default;

    /// Called by the producer. Returns `false` only when the record was dropped under `DROP_NEWEST`.
    bool push(const T& value)
    {
        const auto write = writePosition.load(std::memory_order_relaxed);
        const auto read = readPosition.load(std::memory_order_acquire);
        if (write - read >= capacity() and overflowPolicy == OverflowPolicy::DROP_NEWEST)
        {
            droppedCount.fetch_add(1, std::memory_order_relaxed);
            return false;
        }

        Slot& slot = slots[write & slotMask];
        slot.sequence.store(sequenceForWrite(write), std::memory_order_release);
        slot.value = value;
        slot.sequence.store(sequenceForCommit(write), std::memory_order_release);
        writePosition.store(write + 1, std::memory_order_release);
        return true;
    }

    /// Called by the consumer. Returns `false` when the ring is empty.
    bool tryPop(T& out)
    {
        auto read = readPosition.load(std::memory_order_relaxed);
        while (true)
        {
            const auto write = writePosition.load(std::memory_order_acquire);
            if (read == write)
            {
                return false;
            }

            Slot& slot = slots[read & slotMask];
            const auto expected = sequenceForCommit(read);
            if (slot.sequence.load(std::memory_order_acquire) == expected)
            {
                /// The copy races with a possible overwrite; the second sequence load tells us whether it stayed intact.
                T candidate = slot.value;
                if (slot.sequence.load(std::memory_order_acquire) == expected)
                {
                    readPosition.store(read + 1, std::memory_order_release);
                    out = candidate;
                    return true;
                }
            }

            /// The slot was recycled before we copied it, so this record is lost.
            overwrittenCount.fetch_add(1, std::memory_order_relaxed);
            readPosition.store(read + 1, std::memory_order_release);
            ++read;
        }
    }

    /// Number of records currently waiting, clamped to the capacity.
    [[nodiscard]] size_t size() const
    {
        const auto write = writePosition.load(std::memory_order_acquire);
        const auto read = readPosition.load(std::memory_order_acquire);
        const auto pending = write > read ? write - read : 0;
        return static_cast<size_t>(std::min<uint64_t>(pending, capacity()));
    }

    [[nodiscard]] size_t capacity() const { return slotMask + 1; }

    [[nodiscard]] uint64_t dropped() const { return droppedCount.load(std::memory_order_relaxed); }

    [[nodiscard]] uint64_t overwritten() const { return overwrittenCount.load(std::memory_order_relaxed); }

    [[nodiscard]] OverflowPolicy policy() const { return overflowPolicy; }

private:
    struct Slot
    {
        std::atomic<uint64_t> sequence{0};
        T value{};
    };

    static constexpr uint64_t sequenceForWrite(uint64_t position) { return 2 * position + 1; }

    static constexpr uint64_t sequenceForCommit(uint64_t position) { return 2 * position + 2; }

    static size_t roundUpToPowerOfTwo(size_t requested)
    {
        size_t capacity = 2;
        while (capacity < requested)
        {
            capacity <<= 1;
        }
        return capacity;
    }

    const size_t slotMask;
    const OverflowPolicy overflowPolicy;
    std::unique_ptr<Slot[]> slots;
    /// Only touched by the producer.
    std::atomic<uint64_t> writePosition{0};
    /// Only touched by the consumer.
    std::atomic<uint64_t> readPosition{0};
    std::atomic<uint64_t> droppedCount{0};
    std::atomic<uint64_t> overwrittenCount{0};
};

}
