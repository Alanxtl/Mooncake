#include "segment/pool_write_access.h"
#include "segment/pool_read_access.h"

namespace mooncake {
namespace {
ErrorCode LogAndFilterRemountError(const std::string& segment_name,
                                   ErrorCode err) {
    if (err == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
        err == ErrorCode::INTERNAL_ERROR) {
        LOG(ERROR) << "segment_name=" << segment_name
                   << ", error=fail_to_remount_segment";
        return err;
    }
    if (err == ErrorCode::INVALID_PARAMS) {
        LOG(WARNING) << "segment_name=" << segment_name
                     << ", warn=invalid_params";
    } else if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
        LOG(WARNING) << "segment_name=" << segment_name
                     << ", warn=segment_already_exists";
    } else if (err != ErrorCode::OK) {
        LOG(ERROR) << "segment_name=" << segment_name
                   << ", error=unexpected_error (" << err << ")";
    }
    return ErrorCode::OK;
}
Segment AsRegion(const NoFSegment& disk) {
    Segment s;
    s.id = disk.id;
    s.name = disk.name;
    s.size = disk.size;
    s.base = disk.base;
    s.te_endpoint = disk.te_endpoint;
    s.protocol = "nvmeof";
    return s;
}
NoFSegment AsNoF(const Segment& s) {
    NoFSegment disk;
    disk.id = s.id;
    disk.name = s.name;
    disk.size = s.size;
    disk.base = s.base;
    disk.te_endpoint = s.te_endpoint;
    return disk;
}
bool ValidPlacement(const Segment& s) {
    return (!s.locality || s.locality->numa_node >= 0) &&
           (s.protocol != "mnnvl" ||
            (s.physical_placement && s.physical_placement->Valid()));
}
bool SamePlacement(const Segment& a, const Segment& b) {
    return a.protocol == b.protocol &&
           bool(a.physical_placement) == bool(b.physical_placement) &&
           (!a.physical_placement ||
            *a.physical_placement == *b.physical_placement);
}
}  // namespace
SegmentPool::SegmentPool(RegionDriverRegistry drivers)
    : region_drivers_(std::move(drivers)) {
    if (const auto* cxl =
            dynamic_cast<const CxlRegionDriver*>(GetDriver(RegionKind::CXL)))
        cxl->Allocator()->AttachUsageTracker(usage_tracker_);
}
SegmentPool::SegmentPool(BufferAllocatorType type) {
    region_drivers_.emplace(RegionKind::HOST_MEMORY,
                            std::make_unique<NativeRegionDriver>(type));
    region_drivers_.emplace(RegionKind::NOF,
                            std::make_unique<NoFRegionDriver>(type));
}
ErrorCode SegmentPool::InitializeCxl(const std::string& path, size_t size) {
    auto allocator = CreateBufferAllocator(BufferAllocatorType::CACHELIB, path,
                                           DEFAULT_CXL_BASE, size, path, "cxl");
    if (!allocator) return allocator.error();
    std::unique_lock lock(pool_mutex_);
    if (GetDriver(RegionKind::CXL)) return ErrorCode::SEGMENT_ALREADY_EXISTS;
    (*allocator)->AttachUsageTracker(usage_tracker_);
    region_drivers_.emplace(RegionKind::CXL, std::make_unique<CxlRegionDriver>(
                                                 std::move(*allocator)));
    return ErrorCode::OK;
}
bool SegmentPool::HasCxl() const {
    std::shared_lock lock(pool_mutex_);
    return GetDriver(RegionKind::CXL) != nullptr;
}

tl::expected<RestoredBufferAllocator, ErrorCode> SegmentPool::PrepareCxlRestore(
    std::span<const AllocatedBuffer::Descriptor> descriptors) const {
    std::shared_ptr<BufferAllocatorBase> shared;
    {
        std::shared_lock lock(pool_mutex_);
        const auto* driver =
            dynamic_cast<const CxlRegionDriver*>(GetDriver(RegionKind::CXL));
        if (!driver)
            return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        shared = driver->Allocator();
        if (shared->size())
            return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::vector<LiveAllocation> live;
    live.reserve(descriptors.size());
    for (const auto& desc : descriptors) {
        if (desc.protocol_ != "cxl")
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        live.push_back({desc.buffer_address_, desc.size_});
    }
    auto imported = ImportBufferAllocator(
        BufferAllocatorType::CACHELIB, shared->getSegmentName(), shared->base(),
        shared->capacity(), shared->getTransportEndpoint(), "cxl", live);
    if (!imported) return tl::unexpected(imported.error());
    for (size_t i = 0; i < descriptors.size(); ++i)
        imported->buffers[i]->change_to_cxl(descriptors[i].transport_endpoint_);
    return imported;
}

// The restore lifecycle excludes writers between preparation and publication.
void SegmentPool::CommitCxlRestore(
    const std::shared_ptr<BufferAllocatorBase>& allocator) {
    std::unique_lock lock(pool_mutex_);
    auto* driver = dynamic_cast<CxlRegionDriver*>(GetDriver(RegionKind::CXL));
    allocator->AttachUsageTracker(usage_tracker_);
    for (const auto& r : catalog_.Regions()) {
        if (r.kind != RegionKind::CXL) continue;
        auto& candidate = *driver->GetResource(r.segment.id)->candidate;
        auto reg = candidate.registration();
        reg->SetAllocatable(false);
        auto next = reg->WithAllocator(allocator);
        next->SetAllocatable(r.status == SegmentStatus::OK);
        candidate.ReplaceRegistration(std::move(next));
    }
    driver->AdoptRestoredAllocator(allocator);
}

bool SegmentPool::HasSegmentByEndpoint(const std::string& endpoint) const {
    auto view = AcquireReadAccess();
    return std::ranges::any_of(view.Catalog().Regions(), [&](const auto& r) {
        return r.segment.te_endpoint == endpoint;
    });
}
bool SegmentPool::GetSegmentBasicInfo(const UUID& id, std::string& name,
                                      std::string& endpoint) const {
    auto view = AcquireReadAccess();
    auto mounted = view.Catalog().Find(id);
    if (!mounted) return false;
    name = mounted->segment.name;
    endpoint = mounted->segment.te_endpoint;
    return true;
}
std::vector<MountedNoFSegmentSnapshot> SegmentPool::MountedNoFSegments() const {
    std::vector<MountedNoFSegmentSnapshot> result;
    auto view = AcquireReadAccess();
    for (const auto& r : view.Catalog().Regions()) {
        if (r.kind != RegionKind::NOF) continue;
        result.push_back({r.segment.id, r.client_id, AsNoF(r.segment), r.status,
                          r.generation});
    }
    return result;
}
tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
SegmentPool::OwnersByName(const std::string& name) const {
    std::vector<NoFSegmentOwnerInfo> result;
    auto view = AcquireReadAccess();
    for (const auto& id : view.Catalog().RegionIds(name)) {
        result.emplace_back(id, view.Catalog().Find(id)->client_id);
    }
    if (result.empty()) return tl::unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    return result;
}
std::optional<UUID> SegmentPool::ReadAccess::GetOwnerClientId(
    const std::string& name) const {
    return catalog_.FindOwnerClientId(name);
}
std::vector<std::string> SegmentPool::ReadAccess::GetHostOrderedSegments(
    const std::string& host, const std::string& key) const {
    std::vector<std::string> names;
    placement_.VisitHostOrderedSegmentNames(host, key, [&](std::string_view n) {
        names.emplace_back(n);
        return false;
    });
    return names;
}
AllocatorManager SegmentPool::ReadAccess::SnapshotPlacement(
    const std::string& source, ReplicaType medium) const {
    AllocatorManager snapshot;
    auto add_kind = [&](AllocationCandidateKind kind) {
        for (const auto* entry : placement_.active_entries(kind)) {
            for (const auto* candidate : entry->candidates)
                snapshot.addRegistration(entry->segment_name,
                                         candidate->registration());
            const auto* mounted = catalog_.Current(entry->segment_name);
            snapshot.SetSegmentMetadata(mounted->segment);
            snapshot.SetOwner(entry->segment_name, mounted->client_id);
        }
    };
    if (medium == ReplicaType::NOF_SSD)
        add_kind(AllocationCandidateKind::NOF);
    else {
        add_kind(AllocationCandidateKind::NATIVE);
        add_kind(AllocationCandidateKind::CXL);
    }
    if (!source.empty()) {
        if (const auto* mounted = catalog_.Current(source))
            snapshot.SetSegmentMetadata(mounted->segment);
    }
    return snapshot;
}
const MountedRegion* SegmentPool::TopologyView::FindByName(
    std::string_view name) const {
    return topology_.catalog_.Current(name);
}
std::shared_ptr<SegmentAllocatorRegistration>
SegmentPool::WriteAccess::Registration(const UUID& id) const {
    const auto* r = catalog_.Find(id);
    return r ? segment_pool_.GetResource(*r)->candidate->registration()
             : nullptr;
}
ErrorCode SegmentPool::WriteAccess::SetRegistrationStatus(
    const std::string& name, SegmentStatus status) {
    const auto* r = FindByName(name);
    if (!r) return ErrorCode::SEGMENT_NOT_FOUND;
    if (r->status == SegmentStatus::UNMOUNTING)
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    return TransitionRegion(*r, *segment_pool_.GetResource(*r), status);
}
ErrorCode SegmentPool::TopologyView::GetClientIdBySegmentName(
    const std::string& name, UUID& id) const {
    auto r = FindByName(name);
    if (!r) return ErrorCode::SEGMENT_NOT_FOUND;
    id = r->client_id;
    return ErrorCode::OK;
}
bool SegmentPool::TopologyView::ExistsSegmentName(
    const std::string& name) const {
    return FindByName(name) || topology_.retained_names_.contains(name);
}
bool SegmentPool::TopologyView::IsSegmentAllocatable(
    const std::string& name) const {
    for (const auto& id : topology_.catalog_.RegionIds(name)) {
        auto r = topology_.catalog_.Find(id);
        if (r->status == SegmentStatus::OK && topology_.GetResource(*r)
                                                  ->candidate->registration()
                                                  ->IsAllocatable())
            return true;
    }
    return false;
}
ErrorCode SegmentPool::TopologyView::GetSegmentStatusByName(
    const std::string& name, SegmentStatus& status) const {
    auto r = FindByName(name);
    if (!r) return ErrorCode::SEGMENT_NOT_FOUND;
    status = r->status;
    return ErrorCode::OK;
}
ErrorCode SegmentPool::TopologyView::GetSegmentStatusById(
    const UUID& id, SegmentStatus& status) const {
    auto r = topology_.catalog_.Find(id);
    if (!r) return ErrorCode::SEGMENT_NOT_FOUND;
    status = r->status;
    return ErrorCode::OK;
}
ErrorCode SegmentPool::TopologyView::GetClientSegments(
    const UUID& owner, std::vector<Segment>& result) const {
    result.clear();
    for (const auto& r : topology_.catalog_.Regions())
        if (r.client_id == owner) result.push_back(r.segment);
    return result.empty() ? ErrorCode::SEGMENT_NOT_FOUND : ErrorCode::OK;
}
ErrorCode SegmentPool::TopologyView::GetAllSegments(
    std::vector<std::string>& result) const {
    result.clear();
    for (const auto& r : topology_.catalog_.Regions())
        if (r.status == SegmentStatus::OK) result.push_back(r.segment.name);
    return ErrorCode::OK;
}
ErrorCode SegmentPool::TopologyView::GetAllSegments(
    std::vector<std::pair<Segment, UUID>>& result) const {
    result.clear();
    for (const auto& r : topology_.catalog_.Regions())
        result.emplace_back(r.segment, r.client_id);
    return ErrorCode::OK;
}
ErrorCode SegmentPool::TopologyView::QuerySegments(const std::string& name,
                                                   size_t& used,
                                                   size_t& capacity) const {
    used = capacity = 0;
    for (const auto& id : topology_.catalog_.RegionIds(name)) {
        auto r = topology_.catalog_.Find(id);
        if (r->status != SegmentStatus::OK) continue;
        const auto& allocator = topology_.GetResource(*r)->allocator();
        used += allocator->size();
        capacity += allocator->capacity();
    }
    return capacity ? ErrorCode::OK : ErrorCode::SEGMENT_NOT_FOUND;
}
bool SegmentPool::TopologyView::HasAllocatedMemory(
    const std::string& name) const {
    for (const auto& id : topology_.catalog_.RegionIds(name))
        if (GetAllocator(id)->size()) return true;
    return false;
}
bool SegmentPool::TopologyView::GetSegment(const UUID& id,
                                           Segment& segment) const {
    auto r = topology_.catalog_.Find(id);
    if (!r) return false;
    segment = r->segment;
    return true;
}
std::shared_ptr<BufferAllocatorBase> SegmentPool::TopologyView::GetAllocator(
    const UUID& id) const {
    auto r = topology_.catalog_.Find(id);
    return r ? topology_.GetResource(*r)->allocator() : nullptr;
}
bool SegmentPool::TopologyView::CanCopyWithinFabric(
    const std::string& source, const std::string& target) const {
    auto a = FindByName(source);
    auto b = FindByName(target);
    return a && b &&
           AllocatorManager::CanCopyWithinFabric(a->segment, b->segment);
}
bool SegmentPool::TopologyView::IsDrainSourceFenced(
    const std::string& name) const {
    return topology_.drain_fences_.contains(name);
}
void SegmentPool::WriteAccess::FenceDrainSource(const std::string& name) {
    segment_pool_.drain_fences_.insert(name);
    SetDrainSourceStatus(name, SegmentStatus::DRAINING);
}
void SegmentPool::WriteAccess::ReleaseDrainSourceFence(
    const std::string& name) {
    segment_pool_.drain_fences_.erase(name);
}
void SegmentPool::WriteAccess::SetDrainSourceStatus(const std::string& name,
                                                    SegmentStatus status) {
    for (const auto& id : catalog_.RegionIds(name)) {
        auto r = catalog_.Find(id);
        if (r->status == SegmentStatus::GRACEFULLY_UNMOUNTING ||
            r->status == SegmentStatus::UNMOUNTING ||
            (r->status == SegmentStatus::DRAINED &&
             status == SegmentStatus::DRAINING))
            continue;
        auto result =
            TransitionRegion(*r, *segment_pool_.GetResource(*r), status);
        DCHECK_EQ(result, ErrorCode::OK);
    }
}
void SegmentPool::WriteAccess::ReleaseUnmountedSegmentName(
    const UUID& id, const std::string& name) {
    auto& retained = segment_pool_.retained_names_;
    auto it = retained.find(name);
    if (it != retained.end() && it->second == id) retained.erase(it);
}
ErrorCode SegmentPool::WriteAccess::BeginUnmount(const UUID& id,
                                                 uint64_t& generation) {
    const auto* r = catalog_.Find(id);
    if (!r) return ErrorCode::SEGMENT_NOT_FOUND;
    auto txn = PrepareUnmount(id, r->client_id);
    if (!txn) return txn.error();
    generation = r->generation;
    return ErrorCode::OK;
}
ErrorCode SegmentPool::WriteAccess::FinishUnmount(const UUID& id,
                                                  const UUID& owner,
                                                  uint64_t generation,
                                                  bool retain) {
    const auto* r = catalog_.Find(id);
    if (!r) return ErrorCode::SEGMENT_NOT_FOUND;
    std::string name = retain ? r->segment.name : std::string{};
    auto result =
        EraseUnmountedRegion(id, owner, SegmentStatus::UNMOUNTING, generation);
    if (retain && result == ErrorCode::OK)
        segment_pool_.retained_names_[std::move(name)] = id;
    return result;
}
ErrorCode SegmentPool::WriteAccess::ValidateRemountSegment(
    const Segment& s, const UUID& owner) const {
    if (!ValidPlacement(s)) return ErrorCode::INVALID_PARAMS;
    auto r = catalog_.Find(s.id);
    if (!r) return ErrorCode::OK;
    const auto& a = r->segment;
    if (r->client_id != owner || a.name != s.name || a.base != s.base ||
        a.size != s.size || a.te_endpoint != s.te_endpoint ||
        a.host_id != s.host_id || !SamePlacement(a, s) ||
        (a.locality && s.locality && *a.locality != *s.locality))
        return ErrorCode::INVALID_PARAMS;
    return ErrorCode::OK;
}
ErrorCode SegmentPool::WriteAccess::MountSegment(
    const Segment& s, ClientSessionSharedPtr session,
    std::shared_ptr<BufferAllocatorBase> allocator) {
    if (!session) return ErrorCode::INVALID_PARAMS;
    const UUID owner = session->ClientId();
    auto valid = ValidateRemountSegment(s, owner);
    if (valid != ErrorCode::OK) return valid;
    if (segment_pool_.retained_names_.contains(s.name))
        return ErrorCode::INVALID_PARAMS;
    if (IsDrainSourceFenced(s.name))
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    for (const auto& id : catalog_.RegionIds(s.name)) {
        const auto* r = catalog_.Find(id);
        if (!SamePlacement(r->segment, s)) return ErrorCode::INVALID_PARAMS;
        if (r->status != SegmentStatus::OK &&
            r->status != SegmentStatus::GRACEFULLY_UNMOUNTING)
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (const auto* current = catalog_.Find(s.id)) {
        if (current->status != SegmentStatus::OK)
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        if (!current->segment.locality && s.locality) {
            catalog_.SetLocality(s.id, s.locality);
            GetAllocator(s.id)->SetLocality(s.locality);
        }
        return ErrorCode::SEGMENT_ALREADY_EXISTS;
    }
    MountedRegion mounted{s, owner, SegmentStatus::OK, RegionKind::HOST_MEMORY};
    mounted.client_registration = true;
    auto txn = allocator ? PrepareAdopt(mounted, std::move(allocator), true)
                         : PrepareWithLiveAllocations(s, owner, {}, 0, session);
    if (!txn) return txn.error();
    auto result = txn->Commit(*this);
    if (result == ErrorCode::OK)
        segment_pool_.GetResource(*catalog_.Find(s.id))
            ->candidate->BindSession(session, true);
    return result;
}
ErrorCode SegmentPool::WriteAccess::MountSegment(const NoFSegment& disk,
                                                 const UUID& owner) {
    for (const auto& r : catalog_.Regions())
        if (r.status == SegmentStatus::OK &&
            r.segment.te_endpoint == disk.te_endpoint)
            return ErrorCode::SEGMENT_ALREADY_EXISTS;
    return MountSegment(AsRegion(disk), owner);
}
tl::expected<RegionMountTxn, ErrorCode>
SegmentPool::WriteAccess::PrepareRestore(
    const NoFSegment& disk, const UUID& owner,
    std::span<const AllocatedBuffer::Descriptor> descriptors) {
    return PrepareRestore(AsRegion(disk), owner, descriptors);
}
ErrorCode SegmentPool::WriteAccess::ReMountSegment(
    const std::vector<NoFSegment>& disks, const UUID& owner) {
    for (const auto& disk : disks) {
        auto e = MountSegment(disk, owner);
        if (e == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
            e == ErrorCode::INTERNAL_ERROR)
            return e;
        if (e != ErrorCode::OK && e != ErrorCode::SEGMENT_ALREADY_EXISTS)
            LOG(WARNING) << "NoF remount " << disk.name << " failed: " << e;
    }
    return ErrorCode::OK;
}
void SegmentPool::WriteAccess::BindClientSession(
    const ClientSessionSharedPtr& session) {
    for (const auto& r : catalog_.Regions())
        if (r.client_id == session->ClientId())
            segment_pool_.GetResource(r)->candidate->BindSession(
                session, r.status == SegmentStatus::OK);
}
void SegmentPool::WriteAccess::BindBufferToSegment(const UUID& id,
                                                   AllocatedBuffer& buffer) {
    segment_pool_.GetResource(*catalog_.Find(id))
        ->candidate->registration()
        ->BindBuffer(buffer);
}
bool SegmentPool::WriteAccess::ReplaceAllocators(
    const std::vector<AllocatorReplacement>& replacements) {
    std::unordered_set<UUID, boost::hash<UUID>> seen;
    for (const auto& x : replacements) {
        const auto* r = catalog_.Find(x.segment_id);
        if (!r || r->status != SegmentStatus::OK || !x.replacement ||
            GetAllocator(x.segment_id) != x.expected ||
            !seen.insert(x.segment_id).second)
            return false;
    }
    for (const auto& x : replacements) {
        if (x.expected == x.replacement) continue;
        const auto& r = *catalog_.Find(x.segment_id);
        auto& candidate = *segment_pool_.GetResource(r)->candidate;
        auto old = candidate.registration();
        x.replacement->SetLocality(r.segment.locality);
        x.replacement->AttachUsageTracker(segment_pool_.usage_tracker_);
        old->SetAllocatable(false);
        candidate.ReplaceRegistration(old->WithAllocator(x.replacement));
    }
    return true;
}
ErrorCode SegmentPool::WriteAccess::ReMountSegment(
    const std::vector<Segment>& segments,
    ClientSessionSharedPtr owner_session) {
    if (!owner_session) {
        return ErrorCode::INVALID_PARAMS;
    }
    for (const auto& segment : segments) {
        auto validation =
            ValidateRemountSegment(segment, owner_session->ClientId());
        if (validation != ErrorCode::OK) {
            return validation;
        }
        ErrorCode err = LogAndFilterRemountError(
            segment.name, MountSegment(segment, owner_session));
        if (err != ErrorCode::OK) {
            return err;
        }
    }

    return ErrorCode::OK;
}

ErrorCode SegmentPool::WriteAccess::ApplyRemountSegments(
    const std::vector<RemountSegmentSpec>& specs,
    const ClientSessionSharedPtr& owner_session) {
    if (!owner_session) {
        return ErrorCode::INVALID_PARAMS;
    }
    const UUID client_id = owner_session->ClientId();
    for (const auto& spec : specs) {
        if (spec.segment == nullptr) {
            return ErrorCode::INVALID_PARAMS;
        }
        ErrorCode validation = ValidateRemountSegment(*spec.segment, client_id);
        if (validation != ErrorCode::OK) {
            return validation;
        }
    }

    std::vector<UUID> mounted_new;
    auto rollback_new = [&] {
        for (const UUID& segment_id : mounted_new) {
            size_t capacity = 0;
            if (BeginUnmount(segment_id, capacity) != ErrorCode::OK ||
                FinishUnmount(segment_id, client_id, capacity) !=
                    ErrorCode::OK) {
                LOG(ERROR) << "segment_id=" << segment_id
                           << ", error=remount_rollback_unmount_failed";
            }
        }
    };

    for (const auto& spec : specs) {
        const Segment& segment = *spec.segment;
        ErrorCode err =
            MountSegment(segment, owner_session, spec.prebuilt_allocator);
        if (err == ErrorCode::OK) {
            mounted_new.push_back(segment.id);
        } else if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
            if (spec.prebuilt_allocator != nullptr) {
                rollback_new();
                return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
            }
        } else {
            ErrorCode fatal = LogAndFilterRemountError(segment.name, err);
            rollback_new();
            return fatal != ErrorCode::OK ? fatal : ErrorCode::INTERNAL_ERROR;
        }
        if (!GetAllocator(segment.id)) {
            rollback_new();
            return ErrorCode::INTERNAL_ERROR;
        }
    }

    BindClientSession(owner_session);
    for (const auto& spec : specs) {
        if (spec.buffers == nullptr) {
            continue;
        }
        for (auto& buffer : *spec.buffers) {
            BindBufferToSegment(spec.segment->id, *buffer);
        }
    }
    return ErrorCode::OK;
}

}  // namespace mooncake
