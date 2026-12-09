#pragma once

#include <memory>
#include <shared_mutex>
#include <span>
#include <string_view>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "segment/catalog.h"
#include "segment/pool.h"

namespace mooncake {

class SegmentPool::WriteAccess final : public TopologyView {
    struct TransactionKey {
        explicit TransactionKey() = default;
    };

   public:
    class RegionMountTxn;
    class RegionUnmountTxn;
    class RegionGracefulUnmountTxn;

    WriteAccess(AccessKey, SegmentPool& segment_pool);

    ErrorCode MountSegment(const Segment& segment, const UUID& client_id);
    tl::expected<RegionMountTxn, ErrorCode> PrepareMount(const Segment& segment,
                                                         const UUID& client_id);
    // Descriptors must use the canonical transport endpoint. The recovery
    // caller resolves segment-name aliases before entering the Pool.
    tl::expected<RegionMountTxn, ErrorCode> PrepareRestore(
        const Segment& segment, const UUID& client_id,
        std::span<const AllocatedBuffer::Descriptor> descriptors);
    tl::expected<RegionMountTxn, ErrorCode> PrepareAdopt(
        MountedRegion mounted, std::shared_ptr<BufferAllocatorBase> allocator,
        bool account_capacity_metrics);

    ErrorCode MountSegment(const Segment&, ClientSessionSharedPtr,
                           std::shared_ptr<BufferAllocatorBase> = nullptr);
    ErrorCode MountSegment(const NoFSegment&, const UUID&);
    tl::expected<RegionMountTxn, ErrorCode> PrepareRestore(
        const NoFSegment&, const UUID&,
        std::span<const AllocatedBuffer::Descriptor>);
    ErrorCode ReMountSegment(const std::vector<Segment>&,
                             ClientSessionSharedPtr);
    ErrorCode ReMountSegment(const std::vector<NoFSegment>&, const UUID&);
    ErrorCode ValidateRemountSegment(const Segment&, const UUID&) const;
    struct RemountSegmentSpec {
        const Segment* segment;
        std::shared_ptr<BufferAllocatorBase> prebuilt_allocator;
        std::vector<std::unique_ptr<AllocatedBuffer>>* buffers;
    };
    ErrorCode ApplyRemountSegments(const std::vector<RemountSegmentSpec>&,
                                   const ClientSessionSharedPtr&);
    void BindClientSession(const ClientSessionSharedPtr&);
    void BindBufferToSegment(const UUID&, AllocatedBuffer&);
    struct AllocatorReplacement {
        UUID segment_id;
        std::shared_ptr<BufferAllocatorBase> expected;
        std::shared_ptr<BufferAllocatorBase> replacement;
    };
    bool ReplaceAllocators(const std::vector<AllocatorReplacement>&);
    ErrorCode BeginUnmount(const UUID&, uint64_t& generation);
    ErrorCode FinishUnmount(const UUID&, const UUID& owner, uint64_t generation,
                            bool retain_name = false);
    void ReleaseUnmountedSegmentName(const UUID&, const std::string&);
    const PlacementIndex& Placement() const {
        return segment_pool_.placement_index_;
    }
    std::shared_ptr<SegmentAllocatorRegistration> Registration(
        const UUID& id) const;
    ErrorCode SetRegistrationStatus(const std::string&, SegmentStatus);
    void FenceDrainSource(const std::string&);
    void ReleaseDrainSourceFence(const std::string&);
    void SetDrainSourceStatus(const std::string&, SegmentStatus);
    void Clear() noexcept;

    tl::expected<RegionUnmountTxn, ErrorCode> PrepareUnmount(
        const UUID& segment_id, const UUID& client_id);
    tl::expected<RegionGracefulUnmountTxn, ErrorCode> PrepareGracefulUnmount(
        const UUID& segment_id, const UUID& client_id);

    const RegionCatalog& Catalog() const;
    ErrorCode SetSegmentStatusByName(std::string_view segment_name,
                                     SegmentStatus status);

   private:
    ErrorCode PublishMount(
        const MountedRegion& mounted, bool existed,
        bool account_capacity_metrics, PreparedRegionResource& prepared,
        const std::weak_ptr<BufferAllocatorBase>& previous_allocator) noexcept;
    ErrorCode RestoreUnmountedRegion(const UUID& segment_id,
                                     const UUID& client_id,
                                     SegmentStatus previous_status,
                                     uint64_t generation);
    tl::expected<RegionMountTxn, ErrorCode> PrepareWithLiveAllocations(
        const Segment& segment, const UUID& client_id,
        const std::vector<LiveAllocation>& live_allocations,
        uint64_t imported_requested_bytes,
        ClientSessionSharedPtr session = nullptr);
    ErrorCode EraseUnmountedRegion(const UUID& segment_id,
                                   const UUID& client_id,
                                   SegmentStatus expected_status,
                                   uint64_t generation);

    ErrorCode TransitionRegion(const MountedRegion& mounted,
                               RegionResource& resource, SegmentStatus status);

    SegmentPool& segment_pool_;
    std::unique_lock<std::shared_mutex> lock_;
    RegionCatalog& catalog_;
};

using RegionMountTxn = SegmentPool::WriteAccess::RegionMountTxn;
using RegionUnmountTxn = SegmentPool::WriteAccess::RegionUnmountTxn;
using RegionGracefulUnmountTxn =
    SegmentPool::WriteAccess::RegionGracefulUnmountTxn;

}  // namespace mooncake

#include "segment/transaction.h"
