#pragma once

#include <shared_mutex>
#include <unordered_set>
#include <utility>

#include "allocation_strategy.h"
#include "segment/nof_snapshot.h"
#include "placement/index.h"
#include "placement/replica_allocator.h"
#include "segment/catalog.h"
#include "segment/region_driver.h"
#include "segment/usage.h"
#include "storage_usage.h"
#include "rpc_types.h"

namespace mooncake {

class SegmentPool final {
    struct AccessKey {
        explicit AccessKey() = default;
    };

   public:
    // Borrowed topology. Its owning ReadAccess or WriteAccess holds the leaf
    // lock.
    class TopologyView {
       public:
        std::shared_ptr<BufferAllocatorBase> GetAllocator(const UUID&) const;
        bool GetSegment(const UUID&, Segment&) const;
        bool CanCopyWithinFabric(const std::string& source,
                                 const std::string& target) const;
        ErrorCode GetClientSegments(const UUID&, std::vector<Segment>&) const;
        ErrorCode GetAllSegments(std::vector<std::string>&) const;
        ErrorCode GetAllSegments(std::vector<std::pair<Segment, UUID>>&) const;
        bool HasAllocatedMemory(const std::string&) const;
        ErrorCode QuerySegments(const std::string&, size_t&, size_t&) const;
        ErrorCode GetClientIdBySegmentName(const std::string&, UUID&) const;
        bool ExistsSegmentName(const std::string&) const;
        bool IsSegmentAllocatable(const std::string&) const;
        ErrorCode GetSegmentStatusByName(const std::string&,
                                         SegmentStatus&) const;
        ErrorCode GetSegmentStatusById(const UUID&, SegmentStatus&) const;
        bool IsDrainSourceFenced(const std::string&) const;
        const MountedRegion* FindByName(std::string_view) const;

       protected:
        TopologyView(const TopologyView&) = delete;
        TopologyView(TopologyView&&) = default;
        explicit TopologyView(const SegmentPool& pool) : topology_(pool) {}
        const SegmentPool& topology_;
    };
    class WriteAccess;
    class ReadAccess;

    explicit SegmentPool(RegionDriverRegistry region_drivers);
    explicit SegmentPool(
        BufferAllocatorType allocator = BufferAllocatorType::CACHELIB);
    ~SegmentPool();

    ErrorCode InitializeCxl(const std::string& path, size_t size);
    tl::expected<RestoredBufferAllocator, ErrorCode> PrepareRestore(
        const Segment& segment,
        std::span<const AllocatedBuffer::Descriptor> descriptors) const;
    bool HasCxl() const;
    tl::expected<RestoredBufferAllocator, ErrorCode> PrepareCxlRestore(
        std::span<const AllocatedBuffer::Descriptor> descriptors) const;
    void CommitCxlRestore(
        const std::shared_ptr<BufferAllocatorBase>& allocator);
    bool HasSegmentByEndpoint(const std::string& endpoint) const;
    bool GetSegmentBasicInfo(const UUID& id, std::string& name,
                             std::string& endpoint) const;
    std::vector<MountedNoFSegmentSnapshot> MountedNoFSegments() const;
    tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode> OwnersByName(
        const std::string& name) const;

    WriteAccess AcquireWriteAccess();
    ReadAccess AcquireReadAccess() const;

    // Holds the Pool read lock through candidate selection and allocation.
    template <ReplicaPlacementPolicy Policy = RandomPlacementPolicy>
    tl::expected<std::vector<Replica>, ErrorCode> AllocateReplicas(
        const ReplicaAllocationRequest& request, Policy policy = {},
        PlacementDiagnostics* diagnostics = nullptr) const {
        auto access = AcquirePlacementAccess();
        auto result = ReplicaAllocator<Policy>(std::move(policy))
                          .Allocate(access, request, diagnostics);
        if (result && request.replicas.mode == ReplicaAllocationMode::Strict &&
            result->size() != request.replicas.count) {
            return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        return result;
    }
    tl::expected<std::vector<Replica>, ErrorCode> AllocateForWrite(
        AllocationStrategy& strategy, const ReplicateConfig& config,
        size_t bytes, const std::string& writer_host, const std::string& key,
        bool& eviction_can_help) const;
    tl::expected<std::vector<Replica>, ErrorCode> AllocateNoF(
        AllocationStrategy& strategy, const ReplicateConfig& config,
        size_t bytes) const;
    tl::expected<Replica, ErrorCode> AllocateInSegment(
        AllocationStrategy& strategy, const AllocatorManager& snapshot,
        size_t size, const std::string& source,
        const std::string& target) const;
    // Allocates one replica under the read lock, with no segment/kind fallback.
    tl::expected<Replica, ErrorCode> AllocateInSegment(
        std::string_view segment_name, AllocationCandidateKind kind,
        size_t size, ReplicaType replica_type = ReplicaType::MEMORY) const;

    [[nodiscard]] StorageUsageSnapshot GetMemoryUsageSnapshot() const;
    [[nodiscard]] StorageUsage GetMemoryUsage() const noexcept {
        return usage_tracker_->GetUsage();
    }

   private:
    ScopedPlacementReadAccess AcquirePlacementAccess() const;
    void ReleaseCapacityMetrics();
    RegionDriver* GetDriver(RegionKind kind);
    const RegionDriver* GetDriver(RegionKind kind) const;
    RegionResource* GetResource(const MountedRegion& mounted);
    const RegionResource* GetResource(const MountedRegion& mounted) const;

    // Reservations survive removal until offboarding is durable.
    std::unordered_map<std::string, UUID> retained_names_;
    std::unordered_set<std::string> drain_fences_;
    mutable std::shared_mutex pool_mutex_;
    PlacementIndex placement_index_;
    RegionDriverRegistry region_drivers_;
    RegionCatalog catalog_;
    std::unordered_set<UUID, boost::hash<UUID>> capacity_accounted_region_ids_;
    std::shared_ptr<StorageUsageTracker> usage_tracker_ =
        std::make_shared<StorageUsageTracker>();
};

}  // namespace mooncake
