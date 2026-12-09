#include "segment/pool.h"
#include "config/replica_selection_config.h"

#include "segment/pool_write_access.h"
#include "segment/pool_read_access.h"

#include "master_metric_manager.h"

#include <utility>
#include <unordered_set>

namespace mooncake {

tl::expected<RestoredBufferAllocator, ErrorCode> SegmentPool::PrepareRestore(
    const Segment& segment,
    std::span<const AllocatedBuffer::Descriptor> descriptors) const {
    RegionResourceSpec spec{segment.id,          segment.name,
                            segment.base,        segment.size,
                            segment.te_endpoint, segment.protocol};
    auto live = BuildRegionLiveAllocations(spec, descriptors);
    if (!live) return tl::unexpected(live.error());
    BufferAllocatorType type;
    const bool nof = segment.protocol == "nvmeof";
    {
        std::shared_lock lock(pool_mutex_);
        const auto* driver =
            GetDriver(nof ? RegionKind::NOF : RegionKind::HOST_MEMORY);
        if (!driver || !driver->allocator_type())
            return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        type = *driver->allocator_type();
    }
    // Import can build a large allocator. Only its immutable configuration
    // is needed until the topology transaction publishes the result.
    return NativeRegionDriver(type,
                              nof ? ReplicaType::NOF_SSD : ReplicaType::MEMORY)
        .Open(spec, *live);
}

SegmentPool::~SegmentPool() { AcquireWriteAccess().Clear(); }

SegmentPool::WriteAccess SegmentPool::AcquireWriteAccess() {
    return WriteAccess(AccessKey{}, *this);
}

SegmentPool::ReadAccess SegmentPool::AcquireReadAccess() const {
    return ReadAccess(AccessKey{}, *this);
}

tl::expected<Replica, ErrorCode> SegmentPool::AllocateInSegment(
    AllocationStrategy& strategy, const AllocatorManager& snapshot, size_t size,
    const std::string& source, const std::string& target) const {
    if (!snapshot.CanCopyWithinFabric(source, target))
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    return strategy.AllocateFrom(snapshot, size, target);
}

ScopedPlacementReadAccess SegmentPool::AcquirePlacementAccess() const {
    return ScopedPlacementReadAccess(placement_index_, catalog_, pool_mutex_);
}

tl::expected<Replica, ErrorCode> SegmentPool::AllocateInSegment(
    std::string_view segment_name, AllocationCandidateKind kind, size_t size,
    ReplicaType replica_type) const {
    auto access = AcquirePlacementAccess();
    return ReplicaAllocator(PreferredOnlyPlacementPolicy(kind))
        .AllocateFrom(access, size, segment_name, replica_type);
}

StorageUsageSnapshot SegmentPool::GetMemoryUsageSnapshot() const {
    std::shared_lock lock(pool_mutex_);
    StorageUsageSnapshot snapshot;
    std::unordered_set<const BufferAllocatorBase*> counted;
    if (const auto* cxl =
            dynamic_cast<const CxlRegionDriver*>(GetDriver(RegionKind::CXL))) {
        const auto& allocator = cxl->Allocator();
        counted.insert(allocator.get());
        auto& region = snapshot.segments[allocator->getSegmentName()];
        region.used_bytes = snapshot.used_bytes = allocator->size();
        region.capacity_bytes = snapshot.capacity_bytes = allocator->capacity();
    }
    for (const auto& mounted : catalog_.Regions()) {
        const auto* resource = GetResource(mounted);
        if (!resource || !resource->allocator() ||
            !counted.insert(resource->allocator().get()).second) {
            continue;
        }
        const size_t used = resource->allocator()->size();
        const size_t capacity = resource->allocator()->capacity();
        snapshot.used_bytes += used;
        snapshot.capacity_bytes += capacity;
        auto& region =
            snapshot.segments[resource->allocator()->getSegmentName()];
        region.used_bytes += used;
        region.capacity_bytes += capacity;
    }
    return snapshot;
}

RegionDriver* SegmentPool::GetDriver(RegionKind kind) {
    return const_cast<RegionDriver*>(std::as_const(*this).GetDriver(kind));
}

const RegionDriver* SegmentPool::GetDriver(RegionKind kind) const {
    auto it = region_drivers_.find(kind);
    return it == region_drivers_.end() ? nullptr : it->second.get();
}

RegionResource* SegmentPool::GetResource(const MountedRegion& mounted) {
    return const_cast<RegionResource*>(
        std::as_const(*this).GetResource(mounted));
}

const RegionResource* SegmentPool::GetResource(
    const MountedRegion& mounted) const {
    auto* driver = GetDriver(mounted.kind);
    return driver ? driver->GetResource(mounted.segment.id) : nullptr;
}

void SegmentPool::ReleaseCapacityMetrics() {
    std::unordered_set<std::string> segment_names;
    for (const auto& id : capacity_accounted_region_ids_) {
        auto mounted = catalog_.Find(id);
        if (mounted != nullptr) {
            if (mounted->kind == RegionKind::NOF) {
                MasterMetricManager::instance().dec_total_nof_capacity(
                    mounted->segment.name, mounted->segment.size);
                continue;
            }
            MasterMetricManager::instance().dec_total_mem_capacity(
                mounted->segment.name, mounted->segment.size);
            segment_names.insert(mounted->segment.name);
        }
    }
    for (const auto& name : segment_names) {
        MasterMetricManager::instance().remove_segment_metrics(name);
    }
    capacity_accounted_region_ids_.clear();
}

tl::expected<std::vector<Replica>, ErrorCode> SegmentPool::AllocateForWrite(
    AllocationStrategy& strategy, const ReplicateConfig& config,
    size_t value_length, const std::string& writer_host_id,
    const std::string& key, bool& eviction_can_help) const {
    eviction_can_help = false;
    std::vector<std::string> preferred_segments;
    auto append_preferred_segment =
        [&preferred_segments](const std::string& segment_name) {
            if (!segment_name.empty() &&
                std::find(preferred_segments.begin(), preferred_segments.end(),
                          segment_name) == preferred_segments.end()) {
                preferred_segments.push_back(segment_name);
            }
        };
    if (!config.preferred_segment.empty()) {
        append_preferred_segment(config.preferred_segment);
    } else {
        for (const auto& preferred_segment : config.preferred_segments) {
            append_preferred_segment(preferred_segment);
        }
    }
    AllocatorManager allocator_snapshot;
    {
        SegmentPool::ReadAccess allocator_access = AcquireReadAccess();
        if (!writer_host_id.empty() && !config.fabric_domain &&
            !config.requester_placement && !config.requester_self_id) {
            auto host_ordered_segments =
                allocator_access.GetHostOrderedSegments(writer_host_id, key);
            if (!host_ordered_segments.empty()) {
                // Keep the vector's preference order while avoiding a
                // growing linear search for every host-ordered name.
                const size_t max_size =
                    preferred_segments.size() + host_ordered_segments.size();
                // Reserve before taking views so appends cannot move the
                // existing preference strings, including SSO strings.
                preferred_segments.reserve(max_size);
                std::unordered_set<std::string_view> seen;
                seen.reserve(max_size);
                seen.insert(preferred_segments.begin(),
                            preferred_segments.end());
                for (const auto& segment_name : host_ordered_segments) {
                    if (!segment_name.empty() &&
                        seen.insert(std::string_view{segment_name}).second) {
                        preferred_segments.push_back(segment_name);
                    }
                }
                VLOG(1) << "key=" << key
                        << ", writer_host_id=" << writer_host_id
                        << ", local_first_preferred_segments="
                        << host_ordered_segments.size();
            }
        }
        allocator_snapshot = allocator_access.SnapshotPlacement();
    }

    if (StoreHcaAffinityEnabled()) {
        allocator_snapshot.SetHcaAffinity(
            config.preferred_hca_names.value_or(std::vector<std::string>{}));
    }
    auto allocation_result = strategy.AllocateForRequest(
        allocator_snapshot, value_length, config, preferred_segments);

    // Only failed or short allocations need this eviction hint. Count on
    // the retained snapshot after releasing the segment read lock, within
    // the same fabric scope AllocateForRequest used, so an unsatisfiable
    // domain does not trigger eviction in healthy foreign fabrics.
    if ((!allocation_result &&
         allocation_result.error() != ErrorCode::INVALID_PARAMS) ||
        (allocation_result &&
         allocation_result->size() != config.replica_num)) {
        const auto resolved = AllocationStrategy::ResolvePlacement(config);
        const auto eligible = allocator_snapshot.FilterForFabric(
            resolved ? resolved->fabric_domain : std::string{});
        // Eviction cannot help a value larger than every serving
        // segment either.
        eviction_can_help =
            eligible.hasEnoughServingNames(config.replica_num) &&
            eligible.hasServingCapacityFor(value_length);
    }

    return allocation_result;
}

tl::expected<std::vector<Replica>, ErrorCode> SegmentPool::AllocateNoF(
    AllocationStrategy& strategy, const ReplicateConfig& config,
    size_t bytes) const {
    auto placement =
        AcquireReadAccess().SnapshotPlacement({}, ReplicaType::NOF_SSD);
    return strategy.Allocate(placement, bytes, config.nof_replica_num,
                             config.preferred_nof_segments, {},
                             ReplicaType::NOF_SSD);
}

}  // namespace mooncake
