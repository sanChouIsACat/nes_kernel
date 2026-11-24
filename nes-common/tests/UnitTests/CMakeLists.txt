# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#    https://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_subdirectory(Util)
add_nes_unit_test(identifier-test "IdentifierTest.cpp")
add_nes_unit_test(timestamp-test "TimestampTest.cpp")
add_nes_unit_test(metrics-ring-buffer-test "MetricsRingBufferTest.cpp")
add_nes_unit_test(metrics-sink-test "MetricsSinkTest.cpp")
add_nes_unit_test(metrics-smoke-test "MetricsSmokeTest.cpp")
add_nes_unit_test(metrics-runtime-test "MetricsRuntimeTest.cpp")
add_nes_unit_test(control-record-queue-test "ControlRecordQueueTest.cpp")
