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

#include <string>
#include <Identifiers/Identifiers.hpp>
#include <Placement/PlacementInput.hpp>
#include <QueryManager/GRPCQuerySubmissionBackend.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <fmt/format.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <SingleNodeWorkerRPCService.grpc.pb.h>
#include <WorkerConfig.hpp>

namespace NES::Test
{
namespace
{
/// A worker built before the RequestVersion RPC existed: the generated service base answers every RPC
/// that is not overridden with UNIMPLEMENTED, which is exactly what such a worker puts on the wire.
class OldWorkerService final : public WorkerRPCService::Service
{
};

/// A worker that answers the placement-config RPC.
class ConfiguredWorkerService final : public WorkerRPCService::Service
{
public:
    bool paymentReceived = false;
    double totalPayment = 0.0;
    double unitReward = 0.0;
    uint64_t allocatedCompute = 0;

    grpc::Status RequestWorkerConfig(grpc::ServerContext*, const google::protobuf::Empty*, WorkerConfigReply* response) override
    {
        response->set_data_address("data:9090");
        response->set_node_kind(WORKER_NODE_KIND_TEMPORARY);
        response->set_compute_capacity(1234);
        response->set_memory_capacity(5678);
        response->set_energy_coefficient(0.25);
        return grpc::Status::OK;
    }

    grpc::Status NotifyPayment(grpc::ServerContext*, const NotifyPaymentRequest* request, google::protobuf::Empty*) override
    {
        paymentReceived = true;
        totalPayment = request->total_payment();
        unitReward = request->unit_reward();
        allocatedCompute = request->allocated_compute();
        return grpc::Status::OK;
    }
};

/// Only `host` matters here; everything else stays default so the ctor's isExplicitlySet() warning stays quiet.
GRPCQuerySubmissionBackend backendFor(const std::string& host)
{
    return GRPCQuerySubmissionBackend{WorkerConfig{
        .host = Host{host},
        .dataAddress = {},
        .maxOperators = {},
        .downstream = {},
        .config = {},
        .kind = NodeKind::STABLE,
        .computeCapacity = ComputeCapacity{0},
        .memoryCapacity = MemoryCapacity{0},
        .energyCoefficient = Coefficient{0.0},
        .downstreamBandwidth = {}}};
}
}

class GRPCQuerySubmissionBackendTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("GRPCQuerySubmissionBackend.log", LogLevel::LOG_DEBUG); }
};

TEST_F(GRPCQuerySubmissionBackendTest, WorkerConfigIsPulled)
{
    ConfiguredWorkerService service;
    int port = 0;
    grpc::ServerBuilder builder;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service);
    const auto server = builder.BuildAndStart();
    ASSERT_NE(server, nullptr);

    const auto backend = backendFor(fmt::format("127.0.0.1:{}", port));
    const auto result = backend.config();
    ASSERT_TRUE(result.has_value()) << result.error().what();
    EXPECT_EQ(result->dataAddress, "data:9090");
    EXPECT_EQ(result->kind, NodeKind::TEMPORARY);
    EXPECT_EQ(result->computeCapacity, ComputeCapacity{1234});
    EXPECT_EQ(result->memoryCapacity, MemoryCapacity{5678});
    EXPECT_EQ(result->energyCoefficient, Coefficient{0.25});

    server->Shutdown();
    server->Wait();
}

TEST_F(GRPCQuerySubmissionBackendTest, ConfigOnOldWorkerReportsNotImplemented)
{
    OldWorkerService service;
    int port = 0;
    grpc::ServerBuilder builder;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service);
    const auto server = builder.BuildAndStart();
    ASSERT_NE(server, nullptr);

    const auto backend = backendFor(fmt::format("127.0.0.1:{}", port));
    const auto result = backend.config();
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), ErrorCode::NotImplemented);

    server->Shutdown();
    server->Wait();
}

TEST_F(GRPCQuerySubmissionBackendTest, VersionOnOldWorkerReportsNotImplemented)
{
    OldWorkerService service;
    int port = 0;
    grpc::ServerBuilder builder;
    /// port 0 lets the kernel pick a free port and write it back, so parallel test runs cannot collide
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service);
    const auto server = builder.BuildAndStart();
    ASSERT_NE(server, nullptr);

    const auto backend = backendFor(fmt::format("127.0.0.1:{}", port));
    const auto result = backend.version();

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), ErrorCode::NotImplemented);

    server->Shutdown();
    server->Wait();
}

TEST_F(GRPCQuerySubmissionBackendTest, PaymentIsSentToWorker)
{
    ConfiguredWorkerService service;
    int port = 0;
    grpc::ServerBuilder builder;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service);
    const auto server = builder.BuildAndStart();
    ASSERT_NE(server, nullptr);

    const auto backend = backendFor(fmt::format("127.0.0.1:{}", port));
    const auto result = backend.notifyPayment(
        PaymentNotification{
            .queryId = DistributedQueryId("payment-test"),
            .payment = NodePayment{
                .worker = Host{fmt::format("127.0.0.1:{}", port)},
                .total = Payment{0.9},
                .unit = UnitReward{0.9},
                .allocatedCompute = ComputeCapacity{1}}});

    ASSERT_TRUE(result.has_value()) << result.error().what();
    EXPECT_TRUE(service.paymentReceived);
    EXPECT_NEAR(service.totalPayment, 0.9, 1e-9);
    EXPECT_NEAR(service.unitReward, 0.9, 1e-9);
    EXPECT_EQ(service.allocatedCompute, 1U);

    server->Shutdown();
    server->Wait();
}

TEST_F(GRPCQuerySubmissionBackendTest, PaymentOnOldWorkerReportsNotImplemented)
{
    OldWorkerService service;
    int port = 0;
    grpc::ServerBuilder builder;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&service);
    const auto server = builder.BuildAndStart();
    ASSERT_NE(server, nullptr);

    const auto backend = backendFor(fmt::format("127.0.0.1:{}", port));
    const auto result = backend.notifyPayment(
        PaymentNotification{
            .queryId = DistributedQueryId("payment-test"),
            .payment = NodePayment{
                .worker = Host{fmt::format("127.0.0.1:{}", port)},
                .total = Payment{0.9},
                .unit = UnitReward{0.9},
                .allocatedCompute = ComputeCapacity{1}}});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), ErrorCode::NotImplemented);

    server->Shutdown();
    server->Wait();
}

/// Pins that only UNIMPLEMENTED maps to NotImplemented; any other gRPC failure must not claim the worker
/// is too old.
TEST_F(GRPCQuerySubmissionBackendTest, VersionOnUnreachableWorkerIsNotNotImplemented)
{
    const auto backend = backendFor("127.0.0.1:1");
    const auto result = backend.version();

    ASSERT_FALSE(result.has_value());
    EXPECT_NE(result.error().code(), ErrorCode::NotImplemented);
}
}
