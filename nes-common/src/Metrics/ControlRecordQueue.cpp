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

#include <Metrics/ControlRecordQueue.hpp>

#include <iterator>
#include <mutex>
#include <utility>
#include <vector>

namespace NES::Metrics
{

void ControlRecordQueue::push(ControlRecord record)
{
    std::lock_guard lock(mutex);
    records.push_back(std::move(record));
}

void ControlRecordQueue::drainInto(std::vector<ControlRecord>& out)
{
    std::lock_guard lock(mutex);
    out.insert(out.end(), std::make_move_iterator(records.begin()), std::make_move_iterator(records.end()));
    records.clear();
}

size_t ControlRecordQueue::size() const
{
    std::lock_guard lock(mutex);
    return records.size();
}

}
