#include "segment/pool_write_access.h"
#include "segment/pool_read_access.h"

#include "master_metric_manager.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <boost/functional/hash.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <mutex>
#include <semaphore>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace mooncake {

namespace {

// RPC layouts before physical placement was added. Keep the upstream HCA
// versions unchanged so older readers never interpret placement as HCA data.
struct LegacyReplicateConfig {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    size_t shared_nvme_kv_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};
    std::vector<std::string> preferred_segments{};
    std::string preferred_segment{};
    std::vector<std::string> preferred_nof_segments{};
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    std::optional<std::vector<std::string>> group_ids{};
    struct_pack::compatible<std::vector<std::string>, 1> session_ids;
};

struct HcaReplicateConfig {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    size_t shared_nvme_kv_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};
    std::vector<std::string> preferred_segments{};
    std::string preferred_segment{};
    std::vector<std::string> preferred_nof_segments{};
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    std::optional<std::vector<std::string>> group_ids{};
    struct_pack::compatible<std::vector<std::string>, 1> session_ids;
    struct_pack::compatible<std::vector<std::string>, 2> preferred_hca_names;
    struct_pack::compatible<std::vector<std::vector<std::string>>, 3>
        per_key_preferred_hca_names;
};

// Current upstream RPC layout, before this branch's physical placement fields.
struct ResidencyReplicateConfig {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    size_t shared_nvme_kv_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};
    std::vector<std::string> preferred_segments{};
    std::string preferred_segment{};
    std::vector<std::string> preferred_nof_segments{};
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    std::optional<std::vector<std::string>> group_ids{};
    struct_pack::compatible<std::vector<std::string>, 1> session_ids;
    struct_pack::compatible<std::vector<std::string>, 2> preferred_hca_names;
    struct_pack::compatible<std::vector<std::vector<std::string>>, 3>
        per_key_preferred_hca_names;
    struct_pack::compatible<std::vector<std::string>, 4> residency_affinity_ids;
};

struct LegacySegment {
    UUID id{0, 0};
    std::string name{};
    uintptr_t base{0};
    size_t size{0};
    std::string te_endpoint{};
    std::string protocol;
    std::string host_id{};
};

struct HcaSegment {
    UUID id{0, 0};
    std::string name{};
    uintptr_t base{0};
    size_t size{0};
    std::string te_endpoint{};
    std::string protocol;
    std::string host_id{};
    struct_pack::compatible<SegmentLocality, 1> locality;
};

TEST(PlacementRpcTest, LegacyLayoutsRemainCompatibleInBothDirections) {
    LegacyReplicateConfig legacy;
    legacy.host_id = "host1";
    legacy.session_ids = std::vector<std::string>{"session1"};
    auto decoded = struct_pack::deserialize<ReplicateConfig>(
        struct_pack::serialize(legacy));
    ASSERT_TRUE(decoded);
    EXPECT_EQ(decoded->host_id, "host1");
    EXPECT_EQ(decoded->SessionId(), "session1");
    EXPECT_FALSE(decoded->requester_placement);
    EXPECT_FALSE(decoded->fabric_domain);
    decoded->requester_self_id = "rack1.host1#g3";
    decoded->fabric_domain = "fabric1";
    decoded->requester_placement =
        PhysicalPlacement{"fabric1", "rack1", "host1", 3, 2};
    const auto bytes = struct_pack::serialize(*decoded);
    auto restored = struct_pack::deserialize<ReplicateConfig>(bytes);
    ASSERT_TRUE(restored);
    ASSERT_TRUE(restored->requester_placement);
    EXPECT_EQ(*restored->requester_placement, *decoded->requester_placement);
    EXPECT_EQ(*restored->requester_self_id, "rack1.host1#g3");
    auto old_reader = struct_pack::deserialize<LegacyReplicateConfig>(bytes);
    ASSERT_TRUE(old_reader);
    EXPECT_EQ(old_reader->host_id, "host1");
    ASSERT_TRUE(old_reader->session_ids);
    EXPECT_EQ(old_reader->session_ids->front(), "session1");

    LegacySegment old_segment;
    old_segment.name = "rack1.host1#g3/numa2";
    old_segment.te_endpoint = "10.0.0.1:18060";
    old_segment.protocol = "mnnvl";
    auto segment =
        struct_pack::deserialize<Segment>(struct_pack::serialize(old_segment));
    ASSERT_TRUE(segment);
    EXPECT_FALSE(segment->physical_placement);
    segment->physical_placement = *decoded->requester_placement;
    const auto segment_bytes = struct_pack::serialize(*segment);
    auto new_segment = struct_pack::deserialize<Segment>(segment_bytes);
    ASSERT_TRUE(new_segment);
    EXPECT_EQ(*new_segment, *segment);
    auto old_segment_reader =
        struct_pack::deserialize<LegacySegment>(segment_bytes);
    ASSERT_TRUE(old_segment_reader);
    EXPECT_EQ(old_segment_reader->te_endpoint, "10.0.0.1:18060");
}

TEST(PlacementRpcTest, HcaAndPlacementExtensionsRemainIndependent) {
    HcaReplicateConfig upstream;
    upstream.session_ids = std::vector<std::string>{"session1"};
    upstream.preferred_hca_names = std::vector<std::string>{"mlx5_0"};
    upstream.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_1"}};
    auto decoded = struct_pack::deserialize<ReplicateConfig>(
        struct_pack::serialize(upstream));
    ASSERT_TRUE(decoded);
    ASSERT_TRUE(decoded->preferred_hca_names);
    EXPECT_EQ(*decoded->preferred_hca_names, *upstream.preferred_hca_names);
    ASSERT_TRUE(decoded->per_key_preferred_hca_names);
    EXPECT_EQ(*decoded->per_key_preferred_hca_names,
              *upstream.per_key_preferred_hca_names);
    EXPECT_FALSE(decoded->requester_placement);
    decoded->requester_self_id = "rack1.host1#g3";
    decoded->fabric_domain = "fabric1";
    decoded->requester_placement =
        PhysicalPlacement{"fabric1", "rack1", "host1", 3, 2};
    auto reader = struct_pack::deserialize<HcaReplicateConfig>(
        struct_pack::serialize(*decoded));
    ASSERT_TRUE(reader);
    ASSERT_TRUE(reader->preferred_hca_names);
    ASSERT_TRUE(reader->per_key_preferred_hca_names);
    EXPECT_EQ(*reader->preferred_hca_names, *upstream.preferred_hca_names);
    EXPECT_EQ(*reader->per_key_preferred_hca_names,
              *upstream.per_key_preferred_hca_names);

    HcaSegment upstream_segment;
    upstream_segment.locality = SegmentLocality{2, {"mlx5_0"}};
    auto segment = struct_pack::deserialize<Segment>(
        struct_pack::serialize(upstream_segment));
    ASSERT_TRUE(segment);
    ASSERT_TRUE(segment->locality);
    EXPECT_FALSE(segment->physical_placement);
    segment->physical_placement = *decoded->requester_placement;
    const auto bytes = struct_pack::serialize(*segment);
    auto restored = struct_pack::deserialize<Segment>(bytes);
    ASSERT_TRUE(restored);
    EXPECT_EQ(*restored, *segment);
    auto old_reader = struct_pack::deserialize<HcaSegment>(bytes);
    ASSERT_TRUE(old_reader);
    ASSERT_TRUE(old_reader->locality);
    EXPECT_EQ(*old_reader->locality, *upstream_segment.locality);
}

TEST(PlacementRpcTest, ResidencyAndPlacementExtensionsRemainIndependent) {
    ResidencyReplicateConfig upstream;
    upstream.session_ids = std::vector<std::string>{"session1"};
    upstream.preferred_hca_names = std::vector<std::string>{"mlx5_0"};
    upstream.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_1"}};
    upstream.residency_affinity_ids = std::vector<std::string>{"affinity1"};
    EXPECT_EQ(struct_pack::get_type_code<ReplicateConfig>(),
              struct_pack::get_type_code<ResidencyReplicateConfig>());
    auto decoded = struct_pack::deserialize<ReplicateConfig>(
        struct_pack::serialize(upstream));
    ASSERT_TRUE(decoded);
    ASSERT_TRUE(decoded->residency_affinity_ids);
    EXPECT_EQ(*decoded->residency_affinity_ids,
              *upstream.residency_affinity_ids);
    EXPECT_FALSE(decoded->requester_self_id);
    EXPECT_FALSE(decoded->fabric_domain);
    EXPECT_FALSE(decoded->requester_placement);

    decoded->requester_self_id = "rack1.host1#g3";
    decoded->fabric_domain = "fabric1";
    decoded->requester_placement =
        PhysicalPlacement{"fabric1", "rack1", "host1", 3, 2};
    const auto bytes = struct_pack::serialize(*decoded);
    auto reader = struct_pack::deserialize<ResidencyReplicateConfig>(bytes);
    ASSERT_TRUE(reader);
    EXPECT_EQ(reader->session_ids, upstream.session_ids);
    EXPECT_EQ(reader->preferred_hca_names, upstream.preferred_hca_names);
    EXPECT_EQ(reader->per_key_preferred_hca_names,
              upstream.per_key_preferred_hca_names);
    EXPECT_EQ(reader->residency_affinity_ids, upstream.residency_affinity_ids);

    auto restored = struct_pack::deserialize<ReplicateConfig>(bytes);
    ASSERT_TRUE(restored);
    EXPECT_EQ(restored->residency_affinity_ids,
              upstream.residency_affinity_ids);
    EXPECT_EQ(restored->requester_self_id, decoded->requester_self_id);
    EXPECT_EQ(restored->fabric_domain, decoded->fabric_domain);
    EXPECT_EQ(restored->requester_placement, decoded->requester_placement);
}

class BlockingOffsetBufferAllocator : public OffsetBufferAllocator {
   public:
    BlockingOffsetBufferAllocator(std::string segment_name, size_t base,
                                  size_t size, std::string transport_endpoint,
                                  std::string transport_protocol)
        : OffsetBufferAllocator(std::move(segment_name), base, size,
                                std::move(transport_endpoint),
                                std::move(transport_protocol)) {}

    void deallocate(AllocatedBuffer* handle) override {
        entered_.release();
        resume_.acquire();
        OffsetBufferAllocator::deallocate(handle);
    }

    std::binary_semaphore entered_{0};
    std::binary_semaphore resume_{0};
};

class BlockingAllocateOffsetBufferAllocator : public OffsetBufferAllocator {
   public:
    BlockingAllocateOffsetBufferAllocator(std::string segment_name, size_t base,
                                          size_t size,
                                          std::string transport_endpoint,
                                          std::string transport_protocol)
        : OffsetBufferAllocator(std::move(segment_name), base, size,
                                std::move(transport_endpoint),
                                std::move(transport_protocol)) {}

    std::unique_ptr<AllocatedBuffer> allocate(size_t size) override {
        entered_.release();
        resume_.acquire();
        return OffsetBufferAllocator::allocate(size);
    }

    std::counting_semaphore<64> entered_{0};
    std::counting_semaphore<64> resume_{0};
};

}  // namespace

// Test fixture for Segment tests
class SegmentTest : public ::testing::Test {
   protected:
    std::shared_ptr<ClientLivenessRecord> SessionFor(const UUID& client_id) {
        auto& session = sessions_[client_id];
        if (!session) {
            session = std::make_shared<ClientLivenessRecord>(
                client_id, ClientLivenessRecord::Clock::now());
        }
        return session;
    }

    std::unordered_map<UUID, std::shared_ptr<ClientLivenessRecord>,
                       boost::hash<UUID>>
        sessions_;

    void SetUp() override {
        // Initialize glog for logging
        google::InitGoogleLogging("EvictionStrategyTest");
        FLAGS_logtostderr = 1;  // Output logs to stderr
    }

    void TearDown() override {
        // Cleanup glog
        google::ShutdownGoogleLogging();
    }

    void ValidateMountedSegments(const SegmentPool::WriteAccess& view,
                                 const std::vector<Segment>& segments,
                                 const std::vector<UUID>& client_ids) {
        ASSERT_EQ(view.Catalog().Regions().size(), segments.size());
        for (size_t i = 0; i < segments.size(); ++i) {
            auto r = view.Catalog().Find(segments[i].id);
            ASSERT_NE(r, nullptr);
            EXPECT_EQ(r->segment, segments[i]);
            EXPECT_EQ(r->client_id, client_ids[i]);
            EXPECT_EQ(r->status, SegmentStatus::OK);
            auto allocator = view.GetAllocator(segments[i].id);
            ASSERT_NE(allocator, nullptr);
            EXPECT_EQ(allocator->capacity(), segments[i].size);
            auto candidates = view.Placement().Find(
                segments[i].name, AllocationCandidateKind::NATIVE);
            ASSERT_NE(candidates, nullptr);
            EXPECT_TRUE(
                std::ranges::any_of(candidates->candidates, [&](const auto* c) {
                    return c->allocator_handle() == allocator;
                }));
        }
    }

    void ValidateMountedSegment(const SegmentPool::WriteAccess& view,
                                const Segment segment, const UUID& client_id) {
        std::vector<Segment> segments;
        segments.push_back(segment);
        std::vector<UUID> client_ids;
        client_ids.push_back(client_id);
        ValidateMountedSegments(view, segments, client_ids);
    }

    bool HasAllocatorForSegment(const SegmentPool::WriteAccess& view,
                                const UUID& id) {
        const auto* region = view.Catalog().Find(id);
        if (!region) return false;
        const auto* entry = view.Placement().Find(
            region->segment.name, AllocationCandidateKind::NATIVE);
        return entry &&
               std::ranges::any_of(entry->candidates, [&](const auto* c) {
                   return c->allocator_handle() == view.GetAllocator(id);
               });
    }
    auto HoldSegmentMutexForTesting(SegmentPool& pool) {
        return pool.AcquireWriteAccess();
    }
    auto GetNoFAllocatorForTesting(SegmentPool& pool, const UUID& id) {
        return pool.AcquireReadAccess().GetAllocator(id);
    }
};

TEST_F(SegmentTest, ServingNameThresholdCountsNamesRatherThanFreeSpace) {
    AllocatorManager manager;
    EXPECT_TRUE(manager.hasEnoughServingNames(0));
    EXPECT_FALSE(manager.hasEnoughServingNames(1));

    constexpr size_t kSize = 64 * 1024;
    const auto add = [&](const std::string& name, size_t base,
                         ClientSessionSharedPtr session) {
        return manager.addAllocator(name,
                                    std::make_shared<OffsetBufferAllocator>(
                                        name, base, kSize, name, "tcp"),
                                    std::move(session));
    };
    const auto first_session = SessionFor(generate_uuid());
    const auto second_session = SessionFor(generate_uuid());
    auto first = add("shared", DEFAULT_CXL_BASE, first_session);
    add("shared", DEFAULT_CXL_BASE + kSize, second_session);
    auto full = first->Allocate(kSize);
    ASSERT_TRUE(full);
    ASSERT_FALSE(first->Allocate(1));
    EXPECT_TRUE(manager.hasEnoughServingNames(1));
    EXPECT_FALSE(manager.hasEnoughServingNames(2));
    // Capacity, not free space: both registrations are kSize large and one
    // of them is full.
    EXPECT_TRUE(manager.hasServingCapacityFor(kSize));
    EXPECT_FALSE(manager.hasServingCapacityFor(kSize + 1));

    const auto now = ClientLivenessRecord::Clock::now();
    const auto suspect = [&](const auto& session) {
        ASSERT_EQ(session->Evaluate(now, std::chrono::seconds::zero(),
                                    std::chrono::hours(1)),
                  ClientLivenessTransition::BECAME_SUSPECTED);
    };
    suspect(first_session);
    EXPECT_TRUE(manager.hasEnoughServingNames(1));
    suspect(second_session);
    EXPECT_FALSE(manager.hasEnoughServingNames(1));
    EXPECT_FALSE(manager.hasServingCapacityFor(1));
    ASSERT_EQ(first_session->Observe(now),
              ClientLivenessObservation::RECOVERED_ACTIVE);
    // A full registration still serves when its same-name peer is suspected.
    EXPECT_TRUE(manager.hasEnoughServingNames(1));

    auto snapshot = manager.Snapshot();
    add("other", DEFAULT_CXL_BASE + 2 * kSize, nullptr);
    EXPECT_TRUE(manager.hasEnoughServingNames(2));
    EXPECT_FALSE(manager.hasEnoughServingNames(3));
    EXPECT_FALSE(snapshot.hasEnoughServingNames(2));
    suspect(first_session);
    EXPECT_FALSE(snapshot.hasEnoughServingNames(1));
    EXPECT_TRUE(snapshot.hasEnoughServingNames(0));
    EXPECT_TRUE(manager.hasEnoughServingNames(1));
    EXPECT_FALSE(manager.hasEnoughServingNames(2));
}

// Mount Segment Operations Tests:
TEST_F(SegmentTest, MountSegmentSuccess) {
    SegmentPool segment_manager;
    // Create a valid segment and client ID
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "test_segment";
    segment.size = 1024 * 1024 * 16;
    segment.base = 0x100000000;

    UUID client_id = generate_uuid();

    // Get segment access and attempt to mount
    auto segment_access = segment_manager.AcquireWriteAccess();
    ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
              ErrorCode::OK);

    // Verify segment is properly mounted
    ValidateMountedSegment(segment_access, segment, client_id);
}

TEST_F(SegmentTest, MountAndRemountRequireOwnerSession) {
    SegmentPool manager(BufferAllocatorType::OFFSET);
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "session_owned_segment";
    segment.base = DEFAULT_CXL_BASE;
    segment.size = 64 * 1024 * 1024;
    const UUID owner = generate_uuid();
    auto session = SessionFor(owner);
    auto access = manager.AcquireWriteAccess();

    EXPECT_EQ(access.MountSegment(segment, nullptr), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(access.ReMountSegment({segment}, nullptr),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(access.MountSegment(segment, session), ErrorCode::OK);
    ValidateMountedSegment(access, segment, owner);
    EXPECT_EQ(access.ReMountSegment({segment}, SessionFor(generate_uuid())),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(access.ReMountSegment({segment}, session), ErrorCode::OK);
    ValidateMountedSegment(access, segment, owner);
}

TEST_F(SegmentTest, MnnvlMountRequiresPhysicalIdentity) {
    SegmentPool manager(BufferAllocatorType::OFFSET);
    const auto client_id = generate_uuid();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "mnnvl_segment";
    segment.base = 0x300000000ULL;
    segment.size = 16 * 1024 * 1024;
    segment.te_endpoint = "10.0.0.1:18060";
    segment.protocol = "mnnvl";
    auto access = manager.AcquireWriteAccess();

    // The client injects its operator identity on every MNNVL mount. The
    // master contract must reject mounts that arrive without a valid one,
    // whatever the client version.
    EXPECT_EQ(access.MountSegment(segment, SessionFor(client_id)),
              ErrorCode::INVALID_PARAMS);
    segment.physical_placement =
        PhysicalPlacement{"fabric-a", "rack1", "tray1", -1, 0};
    EXPECT_EQ(access.MountSegment(segment, SessionFor(client_id)),
              ErrorCode::INVALID_PARAMS);
    segment.physical_placement =
        PhysicalPlacement{"fabric-a", "rack1", "tray1", 3, 0};
    EXPECT_EQ(access.MountSegment(segment, SessionFor(client_id)),
              ErrorCode::OK);
    ValidateMountedSegment(access, segment, client_id);
}

TEST_F(SegmentTest, ReadableFabricIdentitySurvivesDrainAndUnmount) {
    SegmentPool manager(BufferAllocatorType::OFFSET);
    const auto client_id = generate_uuid();
    Segment source;
    source.id = generate_uuid();
    source.name = "source";
    source.base = 0x300000000ULL;
    source.size = 16 * 1024 * 1024;
    source.te_endpoint = "10.0.0.1:18060";
    source.protocol = "mnnvl";
    source.physical_placement =
        PhysicalPlacement{"fabric-a", "rack1", "tray1", 3, 0};
    auto target = source;
    target.id = generate_uuid();
    target.name = "target";
    target.base += source.size;
    {
        auto access = manager.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(source, SessionFor(client_id)),
                  ErrorCode::OK);
        ASSERT_EQ(access.MountSegment(target, SessionFor(client_id)),
                  ErrorCode::OK);
        ASSERT_EQ(
            access.SetRegistrationStatus(source.name, SegmentStatus::DRAINING),
            ErrorCode::OK);
        EXPECT_TRUE(access.CanCopyWithinFabric(source.name, target.name));
        EXPECT_FALSE(access.IsSegmentAllocatable(source.name));
    }
    auto check_snapshot = [&](SegmentPool& segments) {
        auto access = segments.AcquireReadAccess();
        auto snapshot = access.SnapshotPlacement(source.name);
        EXPECT_EQ(snapshot.getAllocators(source.name), nullptr);
        EXPECT_EQ(snapshot.getNames(), (std::vector<std::string>{target.name}));
        EXPECT_TRUE(snapshot.CanCopyWithinFabric(source.name, target.name));
        auto ordinary = access.SnapshotPlacement();
        EXPECT_EQ(ordinary.GetSegmentMetadata(source.name), nullptr);
    };
    check_snapshot(manager);

    {
        auto access = manager.AcquireWriteAccess();
        ASSERT_TRUE(access.PrepareGracefulUnmount(
            source.id, access.Catalog().Find(source.id)->client_id));
        EXPECT_TRUE(access.CanCopyWithinFabric(source.name, target.name));
    }
    check_snapshot(manager);
    {
        auto access = manager.AcquireWriteAccess();
        size_t capacity = 0;
        ASSERT_EQ(access.BeginUnmount(source.id, capacity), ErrorCode::OK);
        ASSERT_EQ(access.FinishUnmount(source.id, client_id, capacity),
                  ErrorCode::OK);
        EXPECT_FALSE(access.CanCopyWithinFabric(source.name, target.name));
    }
    auto access = manager.AcquireReadAccess();
    auto removed = access.SnapshotPlacement(source.name);
    EXPECT_EQ(removed.GetSegmentMetadata(source.name), nullptr);
    EXPECT_FALSE(removed.CanCopyWithinFabric(source.name, target.name));
}

TEST_F(SegmentTest, MemoryUsageSnapshotTracksMountedAllocatorState) {
    SegmentPool segment_manager(BufferAllocatorType::OFFSET);
    constexpr size_t kSegmentSize = 16 * 1024 * 1024;
    constexpr size_t kAllocationSize = 4 * 1024 * 1024;

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "usage_snapshot_segment";
    segment.size = kSegmentSize;
    segment.base = 0x100000000;
    UUID client_id = generate_uuid();

    std::shared_ptr<BufferAllocatorBase> allocator;
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
                  ErrorCode::OK);
        allocator = segment_access.GetAllocator(segment.id);
    }
    ASSERT_NE(allocator, nullptr);

    auto buffer = allocator->allocate(kAllocationSize);
    ASSERT_NE(buffer, nullptr);

    auto snapshot = segment_manager.GetMemoryUsageSnapshot();
    auto usage = segment_manager.GetMemoryUsage();
    EXPECT_EQ(snapshot.used_bytes, kAllocationSize);
    EXPECT_EQ(snapshot.capacity_bytes, kSegmentSize);
    EXPECT_DOUBLE_EQ(snapshot.used_ratio(), 0.25);
    EXPECT_EQ(usage.used_bytes, kAllocationSize);
    EXPECT_EQ(usage.capacity_bytes, kSegmentSize);
    EXPECT_DOUBLE_EQ(usage.used_ratio(), 0.25);
    ASSERT_EQ(snapshot.segments.size(), 1u);
    EXPECT_EQ(snapshot.segments.at(segment.name).used_bytes, kAllocationSize);
    EXPECT_EQ(snapshot.segments.at(segment.name).capacity_bytes, kSegmentSize);

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.SetRegistrationStatus(segment.name,
                                                       SegmentStatus::DRAINING),
                  ErrorCode::OK);
    }
    snapshot = segment_manager.GetMemoryUsageSnapshot();
    EXPECT_EQ(snapshot.used_bytes, kAllocationSize);
    EXPECT_EQ(snapshot.capacity_bytes, kSegmentSize);

    buffer.reset();
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        size_t unmount_generation = 0;
        ASSERT_EQ(segment_access.BeginUnmount(segment.id, unmount_generation),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.FinishUnmount(segment.id, client_id,
                                               unmount_generation),
                  ErrorCode::OK);
    }
    allocator.reset();

    snapshot = segment_manager.GetMemoryUsageSnapshot();
    usage = segment_manager.GetMemoryUsage();
    EXPECT_EQ(snapshot.used_bytes, 0u);
    EXPECT_EQ(snapshot.capacity_bytes, 0u);
    EXPECT_DOUBLE_EQ(snapshot.used_ratio(), 0.0);
    EXPECT_EQ(usage.used_bytes, 0u);
    EXPECT_EQ(usage.capacity_bytes, 0u);
}

TEST_F(SegmentTest, AggregateMemoryUsageDoesNotTakeSegmentMutex) {
    SegmentPool segment_manager(BufferAllocatorType::OFFSET);
    std::optional segment_lock{HoldSegmentMutexForTesting(segment_manager)};
    auto usage = std::async(std::launch::async, [&segment_manager] {
        return segment_manager.GetMemoryUsage();
    });

    const auto status = usage.wait_for(std::chrono::seconds(1));
    segment_lock.reset();

    ASSERT_EQ(status, std::future_status::ready);
    EXPECT_EQ(usage.get().capacity_bytes, 0u);
}

TEST_F(SegmentTest, AggregateUsageSurvivesConcurrentUnmountAndDeallocate) {
    SegmentPool segment_manager(BufferAllocatorType::OFFSET);
    constexpr size_t kSegmentSize = 16 * 1024 * 1024;
    constexpr size_t kAllocationSize = 4 * 1024 * 1024;

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "usage_race_segment";
    segment.size = kSegmentSize;
    segment.base = 0x1C0000000;
    UUID client_id = generate_uuid();

    auto blocking = std::make_shared<BlockingOffsetBufferAllocator>(
        segment.name, segment.base, segment.size, segment.te_endpoint,
        segment.protocol);
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
                  ErrorCode::OK);
        auto original = segment_access.GetAllocator(segment.id);
        ASSERT_NE(original, nullptr);
        ASSERT_TRUE(segment_access.ReplaceAllocators(
            {{segment.id, original, blocking}}));
    }
    auto buffer = blocking->allocate(kAllocationSize);
    ASSERT_NE(buffer, nullptr);

    {
        std::thread dealloc_thread([&buffer] { buffer.reset(); });
        struct ResumeAndJoin {
            BlockingOffsetBufferAllocator& blocking;
            std::thread& thread;
            ~ResumeAndJoin() {
                blocking.resume_.release();
                if (thread.joinable()) {
                    thread.join();
                }
            }
        } resume_and_join{*blocking, dealloc_thread};

        ASSERT_TRUE(blocking->entered_.try_acquire_for(std::chrono::seconds(5)))
            << "deallocate did not enter BlockingOffsetBufferAllocator";

        auto segment_access = segment_manager.AcquireWriteAccess();
        size_t unmount_generation = 0;
        ASSERT_EQ(segment_access.BeginUnmount(segment.id, unmount_generation),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.FinishUnmount(segment.id, client_id,
                                               unmount_generation),
                  ErrorCode::OK);
    }
    blocking.reset();

    const auto usage = segment_manager.GetMemoryUsage();
    EXPECT_EQ(usage.used_bytes, 0u);
    EXPECT_EQ(usage.capacity_bytes, 0u);
}

TEST_F(SegmentTest, AggregateMemoryUsageFollowsAllocatorReplacement) {
    SegmentPool segment_manager(BufferAllocatorType::OFFSET);
    constexpr size_t kSegmentSize = 16 * 1024 * 1024;
    constexpr size_t kOldAllocationSize = 4 * 1024 * 1024;
    constexpr size_t kRestoredAllocationSize = 8 * 1024 * 1024;

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "usage_replacement_segment";
    segment.size = kSegmentSize;
    segment.base = 0x180000000;
    UUID client_id = generate_uuid();

    std::shared_ptr<BufferAllocatorBase> old_allocator;
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
                  ErrorCode::OK);
        old_allocator = segment_access.GetAllocator(segment.id);
    }
    ASSERT_NE(old_allocator, nullptr);
    auto old_buffer = old_allocator->allocate(kOldAllocationSize);
    ASSERT_NE(old_buffer, nullptr);

    auto replacement = std::make_shared<OffsetBufferAllocator>(
        segment.name, segment.base, segment.size, segment.te_endpoint,
        segment.protocol);
    auto restored_buffer = replacement->allocate(kRestoredAllocationSize);
    ASSERT_NE(restored_buffer, nullptr);
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_TRUE(segment_access.ReplaceAllocators(
            {{segment.id, old_allocator, replacement}}));
    }
    old_allocator.reset();

    auto usage = segment_manager.GetMemoryUsage();
    EXPECT_EQ(usage.used_bytes, kRestoredAllocationSize);
    EXPECT_EQ(usage.capacity_bytes, kSegmentSize);

    old_buffer.reset();
    usage = segment_manager.GetMemoryUsage();
    EXPECT_EQ(usage.used_bytes, kRestoredAllocationSize);

    restored_buffer.reset();
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        size_t unmount_generation = 0;
        ASSERT_EQ(segment_access.BeginUnmount(segment.id, unmount_generation),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.FinishUnmount(segment.id, client_id,
                                               unmount_generation),
                  ErrorCode::OK);
    }
    replacement.reset();
    EXPECT_EQ(segment_manager.GetMemoryUsage().capacity_bytes, 0u);
}

TEST_F(SegmentTest, ReplaceAllocatorsUpdatesMultipleSegmentsAtomically) {
    SegmentPool segment_manager(BufferAllocatorType::OFFSET);
    constexpr size_t kSegmentSize = 16 * 1024 * 1024;
    const UUID client_id = generate_uuid();

    Segment first;
    first.id = generate_uuid();
    first.name = "replace_batch_first";
    first.size = kSegmentSize;
    first.base = 0x180000000;
    first.locality = SegmentLocality{.numa_node = 1, .hca_names = {"mlx5_0"}};

    Segment second;
    second.id = generate_uuid();
    second.name = "replace_batch_second";
    second.size = kSegmentSize;
    second.base = 0x190000000;

    std::shared_ptr<BufferAllocatorBase> old_first;
    std::shared_ptr<BufferAllocatorBase> old_second;
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.MountSegment(first, SessionFor(client_id)),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.MountSegment(second, SessionFor(client_id)),
                  ErrorCode::OK);
        old_first = segment_access.GetAllocator(first.id);
        old_second = segment_access.GetAllocator(second.id);
    }
    AllocatorManager old_snapshot;
    {
        auto access = segment_manager.AcquireReadAccess();
        old_snapshot = access.SnapshotPlacement();
    }
    const auto old_first_reg = old_snapshot.getAllocators(first.name)->front();
    const auto old_second_reg =
        old_snapshot.getAllocators(second.name)->front();

    auto next_first = std::make_shared<OffsetBufferAllocator>(
        first.name, first.base, first.size, first.te_endpoint, first.protocol);
    auto next_second = std::make_shared<OffsetBufferAllocator>(
        second.name, second.base, second.size, second.te_endpoint,
        second.protocol);

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        // Duplicate target must be rejected with zero side effects on earlier
        // entries in the batch.
        EXPECT_FALSE(segment_access.ReplaceAllocators(
            {{first.id, old_first, next_first},
             {second.id, old_second, next_second},
             {first.id, old_first, next_first}}));
        EXPECT_EQ(segment_access.GetAllocator(first.id), old_first);
        EXPECT_EQ(segment_access.GetAllocator(second.id), old_second);
    }
    EXPECT_EQ(next_first->GetLocalityHandle(), nullptr);
    EXPECT_TRUE(old_first_reg->IsAllocatable());
    EXPECT_TRUE(old_second_reg->IsAllocatable());

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_TRUE(segment_access.ReplaceAllocators(
            {{first.id, old_first, next_first},
             {second.id, old_second, next_second}}));
        EXPECT_EQ(segment_access.GetAllocator(first.id), next_first);
        EXPECT_EQ(segment_access.GetAllocator(second.id), next_second);
    }
    EXPECT_NE(next_first->GetLocalityHandle(), nullptr);
    EXPECT_FALSE(old_first_reg->IsAllocatable());
    EXPECT_FALSE(old_second_reg->IsAllocatable());

    AllocatorManager next_snapshot;
    {
        auto access = segment_manager.AcquireReadAccess();
        next_snapshot = access.SnapshotPlacement();
    }
    EXPECT_EQ(next_snapshot.getAllocators(first.name)->front()->GetAllocator(),
              next_first);
    EXPECT_EQ(next_snapshot.getAllocators(second.name)->front()->GetAllocator(),
              next_second);
}

TEST_F(SegmentTest, MemoryUsageSnapshotCountsSharedCxlAllocatorOnce) {
    constexpr size_t kSegmentSize = 16 * 1024 * 1024;
    constexpr size_t kAllocationSize = 4 * 1024 * 1024;
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        "cxl_pool", 0x200000000, kSegmentSize, "cxl_pool", "cxl");
    RegionDriverRegistry drivers;
    drivers.emplace(RegionKind::CXL,
                    std::make_unique<CxlRegionDriver>(allocator));
    SegmentPool segment_manager(std::move(drivers));

    auto buffer = allocator->allocate(kAllocationSize);
    ASSERT_NE(buffer, nullptr);

    auto snapshot = segment_manager.GetMemoryUsageSnapshot();
    auto usage = segment_manager.GetMemoryUsage();
    EXPECT_EQ(snapshot.used_bytes, kAllocationSize);
    EXPECT_EQ(snapshot.capacity_bytes, kSegmentSize);
    EXPECT_EQ(usage.used_bytes, kAllocationSize);
    EXPECT_EQ(usage.capacity_bytes, kSegmentSize);

    Segment first;
    first.id = generate_uuid();
    first.name = "cxl_client_a";
    first.protocol = "cxl";
    Segment second;
    second.id = generate_uuid();
    second.name = "cxl_client_b";
    second.protocol = "cxl";
    first.size = second.size = allocator->capacity();
    {
        auto topology = segment_manager.AcquireWriteAccess();
        for (const auto& binding : {first, second})
            ASSERT_EQ(topology.MountSegment(binding, UUID{1, 1}),
                      ErrorCode::OK);
    }

    snapshot = segment_manager.GetMemoryUsageSnapshot();
    usage = segment_manager.GetMemoryUsage();
    EXPECT_EQ(snapshot.used_bytes, kAllocationSize);
    EXPECT_EQ(snapshot.capacity_bytes, kSegmentSize);
    EXPECT_EQ(usage.used_bytes, kAllocationSize);
    EXPECT_EQ(usage.capacity_bytes, kSegmentSize);
    ASSERT_EQ(snapshot.segments.size(), 1u);
    EXPECT_EQ(snapshot.segments.at("cxl_pool").used_bytes, kAllocationSize);
    EXPECT_EQ(snapshot.segments.at("cxl_pool").capacity_bytes, kSegmentSize);
}

TEST_F(SegmentTest, NoFUsageSnapshotSurvivesMetricsReset) {
    SegmentPool segment_manager(BufferAllocatorType::OFFSET);
    constexpr size_t kSegmentSize = 16 * 1024 * 1024;
    constexpr size_t kAllocationSize = 4 * 1024 * 1024;

    NoFSegment segment;
    segment.id = generate_uuid();
    segment.name = "nof_usage_snapshot_segment";
    segment.size = kSegmentSize;
    segment.base = 0x300000000;
    segment.te_endpoint = "nof_usage_snapshot_endpoint";
    UUID client_id = generate_uuid();

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.MountSegment(segment, client_id),
                  ErrorCode::OK);
    }
    auto allocator = GetNoFAllocatorForTesting(segment_manager, segment.id);
    ASSERT_NE(allocator, nullptr);
    auto buffer = allocator->allocate(kAllocationSize);
    ASSERT_NE(buffer, nullptr);

    auto snapshot = segment_manager.GetMemoryUsageSnapshot();
    auto usage = segment_manager.GetMemoryUsage();
    EXPECT_EQ(snapshot.used_bytes, kAllocationSize);
    EXPECT_EQ(snapshot.capacity_bytes, kSegmentSize);
    EXPECT_DOUBLE_EQ(snapshot.used_ratio(), 0.25);
    EXPECT_EQ(usage.used_bytes, kAllocationSize);
    EXPECT_EQ(usage.capacity_bytes, kSegmentSize);
    EXPECT_DOUBLE_EQ(usage.used_ratio(), 0.25);

    auto& metrics = MasterMetricManager::instance();
    metrics.reset_allocated_nof_size();
    metrics.reset_total_nof_capacity();
    EXPECT_EQ(metrics.get_allocated_nof_size(), 0);
    EXPECT_EQ(metrics.get_total_nof_capacity(), 0);

    snapshot = segment_manager.GetMemoryUsageSnapshot();
    usage = segment_manager.GetMemoryUsage();
    EXPECT_EQ(snapshot.used_bytes, kAllocationSize);
    EXPECT_EQ(snapshot.capacity_bytes, kSegmentSize);
    EXPECT_DOUBLE_EQ(snapshot.used_ratio(), 0.25);
    EXPECT_EQ(usage.used_bytes, kAllocationSize);
    EXPECT_EQ(usage.capacity_bytes, kSegmentSize);
    EXPECT_DOUBLE_EQ(usage.used_ratio(), 0.25);

    // NOF capacity is still written on mount/unmount, so restore that gauge
    // before teardown. Allocated bytes need no compensation because allocation
    // no longer writes that gauge.
    metrics.inc_total_nof_capacity("", kSegmentSize);
    buffer.reset();
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        size_t unmount_generation = 0;
        ASSERT_EQ(segment_access.BeginUnmount(segment.id, unmount_generation),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.FinishUnmount(segment.id, client_id,
                                               unmount_generation),
                  ErrorCode::OK);
    }
    allocator.reset();
    EXPECT_EQ(segment_manager.GetMemoryUsage().used_bytes, 0u);
    EXPECT_EQ(segment_manager.GetMemoryUsage().capacity_bytes, 0u);
}

// MountSegmentDuplicate Tests:
// 1. MountSegment with the same segment id. The second mount operation return
// SEGMENT_ALREADY_EXISTS.
// 2. Different segment ids may share the client hostname as their name.
TEST_F(SegmentTest, MountSegmentDuplicate) {
    SegmentPool segment_manager;
    // Create a valid segment and client ID
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "test_segment";
    segment.size = 1024 * 1024 * 16;
    segment.base = 0x100000000;

    UUID client_id = generate_uuid();

    // Get segment access and mount first time
    auto segment_access = segment_manager.AcquireWriteAccess();
    ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
              ErrorCode::OK);

    // Verify first mount
    ValidateMountedSegment(segment_access, segment, client_id);

    // Test duplicate mount - mount the same segment again
    ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
              ErrorCode::SEGMENT_ALREADY_EXISTS);

    // Verify state remains the same after duplicate mount
    ValidateMountedSegment(segment_access, segment, client_id);

    // Create a new segment with same name but different ID
    Segment segment2;
    segment2.id = generate_uuid();  // Different ID
    segment2.name = segment.name;   // Same name
    segment2.size = segment.size * 2;
    segment2.base = segment.base + segment.size;

    // RealClient may split one allocation into several segments, all named
    // after the same client hostname.
    ASSERT_EQ(segment_access.MountSegment(segment2, SessionFor(client_id)),
              ErrorCode::OK);

    ValidateMountedSegments(segment_access, {segment, segment2},
                            {client_id, client_id});
}

// UnmountSegmentSuccess:
// 1. Mount a segment and then unmount it. Unmount operation return success.
// 2. Use ValidateMountedSegments function to validate the status of
// SegmentPool.
TEST_F(SegmentTest, UnmountSegmentSuccess) {
    SegmentPool segment_manager;

    // Create and mount a segment
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "test_segment";
    segment.size = 1024 * 1024 * 16;
    segment.base = 0x100000000;

    UUID client_id = generate_uuid();

    // Get segment access and mount
    auto segment_access = segment_manager.AcquireWriteAccess();
    ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
              ErrorCode::OK);

    // Verify segment is mounted correctly
    ValidateMountedSegment(segment_access, segment, client_id);

    // Prepare unmount
    size_t unmount_generation = 0;
    ASSERT_EQ(segment_access.BeginUnmount(segment.id, unmount_generation),
              ErrorCode::OK);
    ASSERT_EQ(unmount_generation,
              segment_access.Catalog().Find(segment.id)->generation);
    ASSERT_EQ(segment_manager.GetMemoryUsage().capacity_bytes, segment.size);

    // Commit unmount
    ASSERT_EQ(
        segment_access.FinishUnmount(segment.id, client_id, unmount_generation),
        ErrorCode::OK);

    // Verify segment is unmounted correctly
    std::vector<Segment> empty_segment_vec;
    std::vector<UUID> empty_client_ids_vec;
    ValidateMountedSegments(segment_access, empty_segment_vec,
                            empty_client_ids_vec);
}

// UnmountSegmentDuplicate:
// 1. Mount a segment and then unmount it twice. The second unmount operation
// returns SEGMENT_NOT_FOUND.
// 2. Only use ValidateMountedSegments function to validate the status of
// SegmentPool. Do not use other interfaces for validation.
TEST_F(SegmentTest, UnmountSegmentDuplicate) {
    SegmentPool segment_manager;

    // Create and mount a segment
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "test_segment";
    segment.size = 1024 * 1024 * 16;
    segment.base = 0x100000000;

    UUID client_id = generate_uuid();

    // Get segment access and mount
    auto segment_access = segment_manager.AcquireWriteAccess();
    ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
              ErrorCode::OK);

    // Verify initial mounted state
    ValidateMountedSegment(segment_access, segment, client_id);

    // First unmount
    size_t unmount_generation = 0;
    ASSERT_EQ(segment_access.BeginUnmount(segment.id, unmount_generation),
              ErrorCode::OK);
    ASSERT_EQ(
        segment_access.FinishUnmount(segment.id, client_id, unmount_generation),
        ErrorCode::OK);

    // Verify segment is unmounted after first unmount
    std::vector<Segment> empty_segment_vec;
    std::vector<UUID> empty_client_ids_vec;
    ValidateMountedSegments(segment_access, empty_segment_vec,
                            empty_client_ids_vec);

    // Second unmount attempt
    unmount_generation = 0;
    ASSERT_EQ(segment_access.BeginUnmount(segment.id, unmount_generation),
              ErrorCode::SEGMENT_NOT_FOUND);

    // Verify segment remains unmounted after second unmount
    ValidateMountedSegments(segment_access, empty_segment_vec,
                            empty_client_ids_vec);
}

TEST_F(SegmentTest, SegmentLifecycleStatusControlsAllocation) {
    SegmentPool segment_manager;

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "status_segment";
    segment.size = 1024 * 1024 * 16;
    segment.base = 0x100000000;

    UUID client_id = generate_uuid();

    auto segment_access = segment_manager.AcquireWriteAccess();
    ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
              ErrorCode::OK);

    SegmentStatus status = SegmentStatus::UNDEFINED;
    ASSERT_EQ(segment_access.GetSegmentStatusByName(segment.name, status),
              ErrorCode::OK);
    EXPECT_EQ(status, SegmentStatus::OK);
    EXPECT_TRUE(segment_access.IsSegmentAllocatable(segment.name));
    EXPECT_TRUE(HasAllocatorForSegment(segment_access, segment.id));

    ASSERT_EQ(segment_access.SetRegistrationStatus(segment.name,
                                                   SegmentStatus::DRAINING),
              ErrorCode::OK);
    ASSERT_EQ(segment_access.GetSegmentStatusByName(segment.name, status),
              ErrorCode::OK);
    EXPECT_EQ(status, SegmentStatus::DRAINING);
    EXPECT_FALSE(segment_access.IsSegmentAllocatable(segment.name));
    EXPECT_FALSE(HasAllocatorForSegment(segment_access, segment.id));

    ASSERT_EQ(segment_access.SetRegistrationStatus(segment.name,
                                                   SegmentStatus::DRAINED),
              ErrorCode::OK);
    ASSERT_EQ(segment_access.GetSegmentStatusByName(segment.name, status),
              ErrorCode::OK);
    EXPECT_EQ(status, SegmentStatus::DRAINED);
    EXPECT_FALSE(segment_access.IsSegmentAllocatable(segment.name));
    EXPECT_FALSE(HasAllocatorForSegment(segment_access, segment.id));

    ASSERT_EQ(
        segment_access.SetRegistrationStatus(segment.name, SegmentStatus::OK),
        ErrorCode::OK);
    ASSERT_EQ(segment_access.GetSegmentStatusByName(segment.name, status),
              ErrorCode::OK);
    EXPECT_EQ(status, SegmentStatus::OK);
    EXPECT_TRUE(segment_access.IsSegmentAllocatable(segment.name));
    EXPECT_TRUE(HasAllocatorForSegment(segment_access, segment.id));
}

TEST_F(SegmentTest, MountRejectsClosedEarlierRegistrationOfSameName) {
    SegmentPool segment_manager;
    Segment first;
    first.id = generate_uuid();
    first.name = "shared_segment";
    first.base = 0x100000000;
    first.size = 16 * 1024 * 1024;

    Segment second = first;
    second.id = generate_uuid();
    second.base = 0x200000000;
    Segment replacement = first;
    replacement.id = generate_uuid();
    replacement.base = 0x300000000;

    const auto client_id = generate_uuid();
    auto session = SessionFor(client_id);
    auto segments = segment_manager.AcquireWriteAccess();
    ASSERT_EQ(segments.MountSegment(first, session), ErrorCode::OK);
    ASSERT_EQ(segments.MountSegment(second, session), ErrorCode::OK);
    for (auto status : {SegmentStatus::DRAINING, SegmentStatus::DRAINED}) {
        segments.SetDrainSourceStatus(first.name, status);
        // The indexed registration is open, while the earlier one is closed.
        ASSERT_EQ(segments.SetRegistrationStatus(first.name, SegmentStatus::OK),
                  ErrorCode::OK);
        EXPECT_EQ(segments.MountSegment(replacement, session),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    size_t capacity = 0;
    ASSERT_EQ(segments.BeginUnmount(first.id, capacity), ErrorCode::OK);
    EXPECT_EQ(segments.MountSegment(replacement, session),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ASSERT_EQ(segments.FinishUnmount(first.id, client_id, capacity),
              ErrorCode::OK);
    ASSERT_TRUE(segments.PrepareGracefulUnmount(
        second.id, segments.Catalog().Find(second.id)->client_id));
    EXPECT_EQ(segments.MountSegment(replacement, session), ErrorCode::OK);
    EXPECT_TRUE(segments.IsSegmentAllocatable(replacement.name));
}

TEST_F(SegmentTest,
       GracefulUnmountStopsDetachedAllocationButKeepsExistingBuffers) {
    SegmentPool segment_manager;
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "graceful_snapshot_segment";
    segment.base = DEFAULT_CXL_BASE;
    segment.size = 64 * 1024 * 1024;
    segment.te_endpoint = "graceful_snapshot_endpoint";
    const UUID client_id = generate_uuid();

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
                  ErrorCode::OK);
    }

    AllocatorManager snapshot;
    {
        auto allocator_access = segment_manager.AcquireReadAccess();
        snapshot = allocator_access.SnapshotPlacement();
    }
    auto registrations = snapshot.getAllocators(segment.name);
    ASSERT_NE(registrations, nullptr);
    ASSERT_EQ(registrations->size(), 1u);
    auto existing_buffer = registrations->front()->Allocate(1024);
    ASSERT_NE(existing_buffer, nullptr);
    EXPECT_TRUE(existing_buffer->isAvailable());
    EXPECT_TRUE(snapshot.hasEnoughServingNames(1));

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_TRUE(segment_access.PrepareGracefulUnmount(
            segment.id, segment_access.Catalog().Find(segment.id)->client_id));
    }

    RandomAllocationStrategy strategy;
    EXPECT_FALSE(snapshot.hasEnoughServingNames(1));
    auto allocation = strategy.AllocateFrom(snapshot, 1024, segment.name);
    ASSERT_FALSE(allocation.has_value());
    EXPECT_EQ(allocation.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(existing_buffer->isAvailable());

    size_t unmount_generation = 0;
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.BeginUnmount(segment.id, unmount_generation),
                  ErrorCode::OK);
        EXPECT_FALSE(existing_buffer->isAvailable());
        ASSERT_EQ(segment_access.FinishUnmount(segment.id, client_id,
                                               unmount_generation),
                  ErrorCode::OK);
    }
    EXPECT_FALSE(existing_buffer->isAvailable());
    EXPECT_FALSE(snapshot.hasEnoughServingNames(1));
}

TEST_F(SegmentTest, BufferLifetimeRetainsClientSessionWithoutRegistration) {
    std::unique_ptr<AllocatedBuffer> buffer;
    std::weak_ptr<ClientLivenessRecord> owner;
    {
        auto record = std::make_shared<ClientLivenessRecord>(
            generate_uuid(), ClientLivenessRecord::Clock::now());
        owner = record;
        auto allocator = std::make_shared<OffsetBufferAllocator>(
            "retained_session", DEFAULT_CXL_BASE, 64 * 1024 * 1024,
            "retained_session_endpoint", "tcp");
        AllocatorManager manager;
        auto registration =
            manager.addAllocator("retained_session", allocator, record);
        buffer = registration->Allocate(1024);
        ASSERT_TRUE(buffer);
        EXPECT_EQ(buffer->getClientSession(), record);
    }
    EXPECT_FALSE(owner.expired());
    EXPECT_TRUE(buffer->getClientSession()->IsServing());
    EXPECT_FALSE(buffer->isAllocatorValid());
    buffer.reset();
    EXPECT_TRUE(owner.expired());
}

TEST_F(SegmentTest, MountedLifetimeTracksSessionServingAndIdempotentRebind) {
    SegmentPool manager(BufferAllocatorType::OFFSET);
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "mounted_session_lifetime";
    segment.base = DEFAULT_CXL_BASE;
    segment.size = 64 * 1024 * 1024;
    segment.te_endpoint = "mounted_session_endpoint";
    const UUID owner = generate_uuid();
    {
        auto access = manager.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(owner)),
                  ErrorCode::OK);
    }
    AllocatorManager snapshot;
    {
        auto access = manager.AcquireReadAccess();
        snapshot = access.SnapshotPlacement();
    }
    auto registration = snapshot.getAllocators(segment.name)->front();
    auto buffer = registration->Allocate(1024);
    ASSERT_TRUE(buffer);
    EXPECT_EQ(buffer->getClientSession(), SessionFor(owner));
    {
        auto access = manager.AcquireWriteAccess();
        // Rebinding the same session must not invalidate existing buffers.
        access.BindClientSession(SessionFor(owner));
    }
    EXPECT_TRUE(buffer->isAvailable());
    const auto now = ClientLivenessRecord::Clock::now();
    EXPECT_TRUE(snapshot.hasEnoughServingNames(1));
    ASSERT_EQ(SessionFor(owner)->Evaluate(now, std::chrono::seconds::zero(),
                                          std::chrono::hours(1)),
              ClientLivenessTransition::BECAME_SUSPECTED);
    EXPECT_TRUE(buffer->isAllocatorValid());
    EXPECT_FALSE(buffer->isAvailable());
    EXPECT_FALSE(registration->Allocate(1024));
    EXPECT_FALSE(snapshot.hasEnoughServingNames(1));
    ASSERT_EQ(SessionFor(owner)->Observe(now),
              ClientLivenessObservation::RECOVERED_ACTIVE);
    EXPECT_TRUE(buffer->isAvailable());
    EXPECT_TRUE(registration->Allocate(1024));
    EXPECT_TRUE(snapshot.hasEnoughServingNames(1));

    // OFFLINE also stops serving before physical resource invalidation.
    ASSERT_EQ(SessionFor(owner)->Evaluate(now, std::chrono::seconds::zero(),
                                          std::chrono::seconds::zero()),
              ClientLivenessTransition::BECAME_SUSPECTED);
    ASSERT_EQ(SessionFor(owner)->Evaluate(now, std::chrono::seconds::zero(),
                                          std::chrono::seconds::zero()),
              ClientLivenessTransition::BECAME_OFFLINE);
    EXPECT_TRUE(buffer->isAllocatorValid());
    EXPECT_FALSE(buffer->isAvailable());
    EXPECT_FALSE(registration->IsAllocatable());
    EXPECT_FALSE(snapshot.hasEnoughServingNames(1));
}

TEST_F(SegmentTest, ReplacingSessionDoesNotReparentOldBuffersOrUndoDraining) {
    SegmentPool manager(BufferAllocatorType::OFFSET);
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "session_incarnation_lifetime";
    segment.base = DEFAULT_CXL_BASE;
    segment.size = 64 * 1024 * 1024;
    segment.te_endpoint = "session_incarnation_endpoint";
    const UUID owner = generate_uuid();
    {
        auto access = manager.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(owner)),
                  ErrorCode::OK);
    }
    const auto snapshot_registration = [&] {
        auto access = manager.AcquireReadAccess();
        auto snapshot = access.SnapshotPlacement();
        const auto* registrations = snapshot.getAllocators(segment.name);
        return registrations && !registrations->empty() ? registrations->front()
                                                        : nullptr;
    };
    auto old_registration = snapshot_registration();
    ASSERT_NE(old_registration, nullptr);
    auto old_buffer = old_registration->Allocate(1024);
    ASSERT_TRUE(old_buffer);
    auto replacement = std::make_shared<ClientLivenessRecord>(
        owner, ClientLivenessRecord::Clock::now());
    {
        auto access = manager.AcquireWriteAccess();
        access.BindClientSession(replacement);
    }
    EXPECT_EQ(old_buffer->getClientSession(), SessionFor(owner));
    EXPECT_FALSE(old_buffer->isAllocatorValid());
    EXPECT_FALSE(old_registration->Allocate(1024));
    auto replacement_registration = snapshot_registration();
    ASSERT_NE(replacement_registration, nullptr);
    auto new_buffer = replacement_registration->Allocate(1024);
    ASSERT_TRUE(new_buffer);
    EXPECT_EQ(new_buffer->getClientSession(), replacement);
    EXPECT_TRUE(new_buffer->isAvailable());

    auto third = std::make_shared<ClientLivenessRecord>(
        owner, ClientLivenessRecord::Clock::now());
    {
        auto access = manager.AcquireWriteAccess();
        ASSERT_EQ(
            access.SetRegistrationStatus(segment.name, SegmentStatus::DRAINING),
            ErrorCode::OK);
        EXPECT_TRUE(new_buffer->isAvailable());
        access.BindClientSession(third);
        EXPECT_FALSE(access.IsSegmentAllocatable(segment.name));
    }
    EXPECT_EQ(snapshot_registration(), nullptr);
    EXPECT_FALSE(replacement_registration->Allocate(1024));
    EXPECT_FALSE(new_buffer->isAvailable());
    EXPECT_EQ(new_buffer->getClientSession(), replacement);
    {
        auto access = manager.AcquireWriteAccess();
        ASSERT_EQ(access.SetRegistrationStatus(segment.name, SegmentStatus::OK),
                  ErrorCode::OK);
    }
    auto third_registration = snapshot_registration();
    ASSERT_NE(third_registration, nullptr);
    auto third_buffer = third_registration->Allocate(1024);
    ASSERT_TRUE(third_buffer);
    EXPECT_EQ(third_buffer->getClientSession(), third);
    EXPECT_FALSE(old_registration->Allocate(1024));
    EXPECT_FALSE(replacement_registration->Allocate(1024));
    EXPECT_FALSE(old_buffer->isAvailable());
    EXPECT_FALSE(new_buffer->isAvailable());
}

TEST_F(SegmentTest, DetachedAllocationRejectsReplacedSessionLifetime) {
    SegmentPool manager(BufferAllocatorType::OFFSET);
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "allocation_session_replacement";
    segment.base = DEFAULT_CXL_BASE;
    segment.size = 64 * 1024 * 1024;
    segment.te_endpoint = "allocation_session_endpoint";
    const UUID owner = generate_uuid();
    auto blocking = std::make_shared<BlockingAllocateOffsetBufferAllocator>(
        segment.name, segment.base, segment.size, segment.te_endpoint,
        segment.protocol);
    {
        auto access = manager.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(owner)),
                  ErrorCode::OK);
        ASSERT_TRUE(access.ReplaceAllocators(
            {{segment.id, access.GetAllocator(segment.id), blocking}}));
    }
    AllocatorManager snapshot;
    {
        auto access = manager.AcquireReadAccess();
        snapshot = access.SnapshotPlacement();
    }
    auto registration = snapshot.getAllocators(segment.name)->front();
    auto allocation = std::async(std::launch::async,
                                 [&] { return registration->Allocate(1024); });
    const bool entered =
        blocking->entered_.try_acquire_for(std::chrono::seconds(5));
    if (entered) {
        auto access = manager.AcquireWriteAccess();
        access.BindClientSession(std::make_shared<ClientLivenessRecord>(
            owner, ClientLivenessRecord::Clock::now()));
    }
    blocking->resume_.release();
    ASSERT_TRUE(entered);
    EXPECT_EQ(allocation.get(), nullptr);
    EXPECT_FALSE(registration->IsAllocatable());
    AllocatorManager next_snapshot;
    {
        auto access = manager.AcquireReadAccess();
        next_snapshot = access.SnapshotPlacement();
    }
    auto next_registration = next_snapshot.getAllocators(segment.name)->front();
    EXPECT_NE(next_registration, registration);
    EXPECT_TRUE(next_registration->IsAllocatable());
    EXPECT_FALSE(snapshot.hasEnoughServingNames(1));
    EXPECT_TRUE(next_snapshot.hasEnoughServingNames(1));
}

TEST_F(SegmentTest, HostOrderedSegmentsTracksMountStatusAndUnmount) {
    SegmentPool segment_manager;

    Segment segment0;
    segment0.id = generate_uuid();
    segment0.name = "host0_segment";
    segment0.size = 1024 * 1024 * 16;
    segment0.base = 0x100000000;
    segment0.host_id = "host0";

    Segment segment1;
    segment1.id = generate_uuid();
    segment1.name = "host1_segment";
    segment1.size = 1024 * 1024 * 16;
    segment1.base = 0x200000000;
    segment1.host_id = "host1";

    UUID client_id = generate_uuid();

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.MountSegment(segment0, SessionFor(client_id)),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.MountSegment(segment1, SessionFor(client_id)),
                  ErrorCode::OK);
    }

    {
        auto allocator_access = segment_manager.AcquireReadAccess();
        auto ordered =
            allocator_access.GetHostOrderedSegments("host1", "test_key");
        ASSERT_GE(ordered.size(), 2u);
        EXPECT_EQ(ordered[0], segment1.name);
    }

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.SetRegistrationStatus(segment1.name,
                                                       SegmentStatus::DRAINING),
                  ErrorCode::OK);
    }

    {
        auto allocator_access = segment_manager.AcquireReadAccess();
        auto ordered =
            allocator_access.GetHostOrderedSegments("host1", "test_key");
        ASSERT_EQ(ordered.size(), 1u);
        EXPECT_EQ(ordered[0], segment0.name);
    }

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.SetRegistrationStatus(segment1.name,
                                                       SegmentStatus::OK),
                  ErrorCode::OK);
        size_t unmount_generation = 0;
        ASSERT_EQ(segment_access.BeginUnmount(segment1.id, unmount_generation),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.FinishUnmount(segment1.id, client_id,
                                               unmount_generation),
                  ErrorCode::OK);
    }

    {
        auto allocator_access = segment_manager.AcquireReadAccess();
        auto ordered =
            allocator_access.GetHostOrderedSegments("host1", "test_key");
        ASSERT_EQ(ordered.size(), 1u);
        EXPECT_EQ(ordered[0], segment0.name);
    }
}

TEST_F(SegmentTest, GracefulFenceRejectsInflightAllocationBeforeFinalUnmount) {
    SegmentPool pool(BufferAllocatorType::OFFSET);
    Segment segment;
    segment.id = generate_uuid();
    segment.name = segment.te_endpoint = "fenced";
    segment.base = DEFAULT_CXL_BASE;
    segment.size = 64 * 1024 * 1024;
    const auto owner = generate_uuid();
    auto blocking = std::make_shared<BlockingAllocateOffsetBufferAllocator>(
        segment.name, segment.base, segment.size, segment.te_endpoint,
        segment.protocol);
    ASSERT_EQ(pool.AcquireWriteAccess().MountSegment(segment, SessionFor(owner),
                                                     blocking),
              ErrorCode::OK);
    auto snapshot = pool.AcquireReadAccess().SnapshotPlacement();
    auto registration = snapshot.getAllocators(segment.name)->front();
    blocking->resume_.release();
    auto live = registration->Allocate(4096);
    blocking->entered_.acquire();
    ASSERT_TRUE(live);
    constexpr size_t workers = 16;
    std::vector<std::future<std::unique_ptr<AllocatedBuffer>>> allocations;
    for (size_t i = 0; i < workers; ++i)
        allocations.push_back(std::async(
            std::launch::async, [&] { return registration->Allocate(4096); }));
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    size_t entered = 0;
    while (entered < workers && blocking->entered_.try_acquire_until(deadline))
        ++entered;
    auto graceful =
        pool.AcquireWriteAccess().PrepareGracefulUnmount(segment.id, owner);
    blocking->resume_.release(workers);
    ASSERT_EQ(entered, workers);
    ASSERT_TRUE(graceful);
    for (auto& allocation : allocations) EXPECT_EQ(allocation.get(), nullptr);
    EXPECT_EQ(registration->Allocate(4096), nullptr);
    EXPECT_TRUE(live->isAllocatorValid());
    EXPECT_EQ(blocking->size(), 4096u);
    {
        auto topology = pool.AcquireWriteAccess();
        EXPECT_EQ(std::move(*graceful).Finalize(topology), ErrorCode::OK);
    }
    EXPECT_FALSE(live->isAllocatorValid());
    live.reset();
    EXPECT_EQ(blocking->size(), 0u);
}

TEST_F(SegmentTest, DetachedAllocationDoesNotBlockLivenessTransition) {
    SegmentPool segment_manager(BufferAllocatorType::OFFSET);
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "allocation_liveness_transition_segment";
    segment.base = DEFAULT_CXL_BASE;
    segment.size = 64 * 1024 * 1024;
    segment.te_endpoint = "allocation_liveness_transition_endpoint";
    const UUID client_id = generate_uuid();

    auto blocking = std::make_shared<BlockingAllocateOffsetBufferAllocator>(
        segment.name, segment.base, segment.size, segment.te_endpoint,
        segment.protocol);
    AllocatorManager snapshot;
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
                  ErrorCode::OK);
        auto original = segment_access.GetAllocator(segment.id);
        ASSERT_TRUE(segment_access.ReplaceAllocators(
            {{segment.id, original, blocking}}));
    }
    {
        auto allocator_access = segment_manager.AcquireReadAccess();
        snapshot = allocator_access.SnapshotPlacement();
    }
    const auto* registrations = snapshot.getAllocators(segment.name);
    ASSERT_NE(registrations, nullptr);
    ASSERT_EQ(registrations->size(), 1u);

    auto allocation = std::async(std::launch::async, [&] {
        return registrations->front()->Allocate(1024);
    });
    const bool allocation_entered =
        blocking->entered_.try_acquire_for(std::chrono::seconds(5));
    if (!allocation_entered) {
        blocking->resume_.release();
    }
    ASSERT_TRUE(allocation_entered);
    auto transition = std::async(std::launch::async, [&] {
        return SessionFor(client_id)->Evaluate(
            ClientLivenessRecord::Clock::now(), std::chrono::seconds::zero(),
            std::chrono::hours(1));
    });
    const bool transitioned_during_allocation =
        transition.wait_for(std::chrono::seconds(1)) ==
        std::future_status::ready;
    blocking->resume_.release();

    EXPECT_EQ(transition.get(), ClientLivenessTransition::BECAME_SUSPECTED);
    EXPECT_TRUE(transitioned_during_allocation);
    EXPECT_EQ(allocation.get(), nullptr);
}

TEST_F(SegmentTest, SharedNameIndexesSurviveReverseUnmountOrder) {
    SegmentPool segment_manager;

    Segment segment0;
    segment0.id = generate_uuid();
    segment0.name = "shared_host_segment";
    segment0.size = 1024 * 1024 * 16;
    segment0.base = 0x100000000;
    segment0.host_id = "host1";

    Segment segment1;
    segment1.id = generate_uuid();
    segment1.name = segment0.name;
    segment1.size = 1024 * 1024 * 16;
    segment1.base = 0x200000000;
    segment1.host_id = "host1";

    UUID client_id = generate_uuid();
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.MountSegment(segment0, SessionFor(client_id)),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.MountSegment(segment1, SessionFor(client_id)),
                  ErrorCode::OK);
    }

    {
        auto allocator_access = segment_manager.AcquireReadAccess();
        auto ordered =
            allocator_access.GetHostOrderedSegments("host1", "test_key");
        ASSERT_EQ(ordered.size(), 1u);
        EXPECT_EQ(ordered[0], segment0.name);
    }

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        size_t unmount_generation = 0;
        ASSERT_EQ(segment_access.BeginUnmount(segment1.id, unmount_generation),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.FinishUnmount(segment1.id, client_id,
                                               unmount_generation),
                  ErrorCode::OK);
        EXPECT_TRUE(segment_access.ExistsSegmentName(segment0.name));
        EXPECT_TRUE(segment_access.IsSegmentAllocatable(segment0.name));
        UUID indexed_owner;
        ASSERT_EQ(segment_access.GetClientIdBySegmentName(segment0.name,
                                                          indexed_owner),
                  ErrorCode::OK);
        EXPECT_EQ(indexed_owner, client_id);
    }

    {
        auto allocator_access = segment_manager.AcquireReadAccess();
        auto ordered =
            allocator_access.GetHostOrderedSegments("host1", "test_key");
        ASSERT_EQ(ordered.size(), 1u);
        EXPECT_EQ(ordered[0], segment0.name);
    }

    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        size_t unmount_generation = 0;
        ASSERT_EQ(segment_access.BeginUnmount(segment0.id, unmount_generation),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.FinishUnmount(segment0.id, client_id,
                                               unmount_generation),
                  ErrorCode::OK);
        EXPECT_FALSE(segment_access.ExistsSegmentName(segment0.name));
    }

    {
        auto allocator_access = segment_manager.AcquireReadAccess();
        auto ordered =
            allocator_access.GetHostOrderedSegments("host1", "test_key");
        EXPECT_TRUE(ordered.empty());
    }
}

TEST_F(SegmentTest, HostOrderedSegmentsRotateWithinSameHostByKey) {
    SegmentPool segment_manager;

    Segment segment_a;
    segment_a.id = generate_uuid();
    segment_a.name = "host1_segment_a";
    segment_a.size = 1024 * 1024 * 16;
    segment_a.base = 0x100000000;
    segment_a.host_id = "host1";

    Segment segment_b;
    segment_b.id = generate_uuid();
    segment_b.name = "host1_segment_b";
    segment_b.size = 1024 * 1024 * 16;
    segment_b.base = 0x200000000;
    segment_b.host_id = "host1";

    UUID client_id = generate_uuid();
    {
        auto segment_access = segment_manager.AcquireWriteAccess();
        ASSERT_EQ(segment_access.MountSegment(segment_a, SessionFor(client_id)),
                  ErrorCode::OK);
        ASSERT_EQ(segment_access.MountSegment(segment_b, SessionFor(client_id)),
                  ErrorCode::OK);
    }

    const std::string key = "stable_rotation_key";
    std::vector<std::string> sorted_segments = {segment_a.name, segment_b.name};
    std::sort(sorted_segments.begin(), sorted_segments.end());
    const size_t start = std::hash<std::string>{}(key) % sorted_segments.size();

    auto allocator_access = segment_manager.AcquireReadAccess();
    auto ordered = allocator_access.GetHostOrderedSegments("host1", key);
    ASSERT_EQ(ordered.size(), 2u);
    EXPECT_EQ(ordered[0], sorted_segments[start]);
    EXPECT_EQ(ordered[1],
              sorted_segments[(start + 1) % sorted_segments.size()]);
}

TEST_F(SegmentTest, PrepareUnmountDrainedSegment) {
    SegmentPool segment_manager;

    Segment segment;
    segment.id = generate_uuid();
    segment.name = "drained_segment";
    segment.size = 1024 * 1024 * 16;
    segment.base = 0x100000000;

    UUID client_id = generate_uuid();

    auto segment_access = segment_manager.AcquireWriteAccess();
    ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
              ErrorCode::OK);
    ASSERT_EQ(segment_access.SetRegistrationStatus(segment.name,
                                                   SegmentStatus::DRAINED),
              ErrorCode::OK);

    size_t unmount_generation = 0;
    ASSERT_EQ(segment_access.BeginUnmount(segment.id, unmount_generation),
              ErrorCode::OK);
    ASSERT_EQ(
        segment_access.FinishUnmount(segment.id, client_id, unmount_generation),
        ErrorCode::OK);

    std::vector<Segment> empty_segments;
    std::vector<UUID> empty_client_ids;
    ValidateMountedSegments(segment_access, empty_segments, empty_client_ids);
}

// ReMountSegmentSuccess:
// 1. Mount a segment A;
// 2. Remount two segments: A and B where A is already mounted and B is a new
// segment. The remount operation return success.
// 3. Only use ValidateMountedSegments function to validate the status of
// SegmentPool. Do not use other interfaces for validation.
TEST_F(SegmentTest, ReMountSegmentSuccess) {
    SegmentPool segment_manager;

    // Create and mount segment A
    Segment segment_a;
    segment_a.id = generate_uuid();
    segment_a.name = "test_segment_a";
    segment_a.size = 1024 * 1024 * 16;
    segment_a.base = 0x100000000;

    UUID client_id = generate_uuid();

    // Get segment access and mount segment A
    auto segment_access = segment_manager.AcquireWriteAccess();
    ASSERT_EQ(segment_access.MountSegment(segment_a, SessionFor(client_id)),
              ErrorCode::OK);

    // Verify segment A is mounted correctly
    ValidateMountedSegment(segment_access, segment_a, client_id);

    // Create segment B
    Segment segment_b;
    segment_b.id = generate_uuid();
    segment_b.name = "test_segment_b";
    segment_b.size = 1024 * 1024 * 32;
    segment_b.base = 0x200000000;

    // Remount both segments A and B
    std::vector<Segment> segments_to_remount = {segment_a, segment_b};
    ASSERT_EQ(segment_access.ReMountSegment(segments_to_remount,
                                            SessionFor(client_id)),
              ErrorCode::OK);

    // Verify both segments are mounted correctly
    std::vector<UUID> client_ids = {client_id, client_id};
    ValidateMountedSegments(segment_access, segments_to_remount, client_ids);
}

// ReMountUnmountingSegment:
// 1. Mount a segment A;
// 2. PrepareUnmount segment A;
// 3. Remount segment A. The remount operation return
// UNAVAILABLE_IN_CURRENT_STATUS.
// 4. CommitUnmount segment A;
// 5. Only use ValidateMountedSegments function to validate the status of
// SegmentPool. Do not use other interfaces for validation.
TEST_F(SegmentTest, ReMountUnmountingSegment) {
    SegmentPool segment_manager;

    // Create and mount segment A
    Segment segment_a;
    segment_a.id = generate_uuid();
    segment_a.name = "test_segment_a";
    segment_a.size = 1024 * 1024 * 16;
    segment_a.base = 0x100000000;

    UUID client_id = generate_uuid();

    // Get segment access and mount segment A
    auto segment_access = segment_manager.AcquireWriteAccess();
    ASSERT_EQ(segment_access.MountSegment(segment_a, SessionFor(client_id)),
              ErrorCode::OK);

    // Verify segment A is mounted correctly
    ValidateMountedSegment(segment_access, segment_a, client_id);

    // Prepare unmount segment A
    size_t unmount_generation = 0;
    ASSERT_EQ(segment_access.BeginUnmount(segment_a.id, unmount_generation),
              ErrorCode::OK);

    // Attempt to remount segment A while it's in UNMOUNTING state
    std::vector<Segment> segments_to_remount = {segment_a};
    ASSERT_EQ(segment_access.ReMountSegment(segments_to_remount,
                                            SessionFor(client_id)),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Complete the unmount process
    ASSERT_EQ(segment_access.FinishUnmount(segment_a.id, client_id,
                                           unmount_generation),
              ErrorCode::OK);

    // Verify segment is completely unmounted
    std::vector<Segment> empty_segment_vec;
    std::vector<UUID> empty_client_ids_vec;
    ValidateMountedSegments(segment_access, empty_segment_vec,
                            empty_client_ids_vec);
}

// QuerySegments:
// 1. Create and mount 10 different segments with different names and different
// client ids;
// 2. Test GetClientSegments, verify the return value is correct.
// 3. Test GetAllSegments, verify the return value is correct.
// 4. Test QuerySegments, verify the return value is correct.
TEST_F(SegmentTest, QuerySegments) {
    SegmentPool segment_manager;
    auto segment_access = segment_manager.AcquireWriteAccess();

    // Create 10 different segments with different names and client IDs
    std::vector<Segment> segments;
    std::vector<UUID> client_ids;
    std::unordered_map<UUID, UUID, boost::hash<UUID>> expected_client_segments;

    for (int i = 0; i < 10; i++) {
        // Create segment
        Segment segment;
        segment.id = generate_uuid();
        segment.name = "test_segment_" + std::to_string(i);
        segment.size = 1024 * 1024 * 16;
        segment.base =
            0x100000000 + (i * 0x100000000);  // Different base addresses

        // Create client ID
        UUID client_id = generate_uuid();

        // Mount segment
        ASSERT_EQ(segment_access.MountSegment(segment, SessionFor(client_id)),
                  ErrorCode::OK);

        // Store for verification
        segments.push_back(segment);
        client_ids.push_back(client_id);
        expected_client_segments[client_id] = segment.id;
    }

    // Verify all segments are mounted correctly
    ValidateMountedSegments(segment_access, segments, client_ids);

    // Test GetClientSegments for each client
    for (size_t i = 0; i < client_ids.size(); i++) {
        std::vector<Segment> client_segments;
        ASSERT_EQ(
            segment_access.GetClientSegments(client_ids[i], client_segments),
            ErrorCode::OK);

        // Verify correct number of segments
        ASSERT_EQ(client_segments.size(), 1);

        // Verify all expected segments are present
        ASSERT_EQ(client_segments[0].id,
                  expected_client_segments[client_ids[i]]);
    }

    // Test GetAllSegments
    std::vector<std::string> all_segments;
    ASSERT_EQ(segment_access.GetAllSegments(all_segments), ErrorCode::OK);

    // Verify correct number of segments
    ASSERT_EQ(all_segments.size(), segments.size());

    // Verify all segment names are present
    for (const auto& segment : segments) {
        ASSERT_NE(
            std::find(all_segments.begin(), all_segments.end(), segment.name),
            all_segments.end());
    }

    // Test QuerySegments for each segment
    for (const auto& segment : segments) {
        size_t used = 0, capacity = 0;
        ASSERT_EQ(segment_access.QuerySegments(segment.name, used, capacity),
                  ErrorCode::OK);

        // Verify capacity matches segment size
        ASSERT_EQ(capacity, segment.size);

        // Verify used space is 0 for newly mounted segments
        ASSERT_EQ(used, 0);
    }

    // Test QuerySegments for non-existent segment
    size_t used = 0, capacity = 0;
    ASSERT_EQ(
        segment_access.QuerySegments("non_existent_segment", used, capacity),
        ErrorCode::SEGMENT_NOT_FOUND);
    ASSERT_EQ(used, 0);
    ASSERT_EQ(capacity, 0);
}

}  // namespace mooncake
