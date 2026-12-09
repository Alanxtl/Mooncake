#include "segment/catalog.h"

namespace mooncake {

const MountedRegion* RegionCatalog::Find(const UUID& segment_id) const {
    auto it = records_.find(segment_id);
    return it == records_.end() ? nullptr : &*it;
}

ErrorCode RegionCatalog::Register(const MountedRegion& mounted) {
    if (Find(mounted.segment.id)) return ErrorCode::SEGMENT_ALREADY_EXISTS;
    auto owner = FindOwnerClientId(mounted.segment.name);
    if (!mounted.client_registration && owner && *owner != mounted.client_id)
        return ErrorCode::INVALID_PARAMS;
    auto record = mounted;
    record.generation = ++next_generation_;
    record.mount_order = record.generation;
    records_.insert(std::move(record));
    return ErrorCode::OK;
}

bool RegionCatalog::Erase(const UUID& segment_id) {
    return records_.erase(segment_id) != 0;
}

bool RegionCatalog::SetStatus(const UUID& segment_id, SegmentStatus status) {
    auto it = records_.find(segment_id);
    if (it == records_.end()) return false;
    if (it->status == status) return true;
    return records_.modify(it, [this, status](MountedRegion& r) noexcept {
        r.status = status;
        r.generation = ++next_generation_;
    });
}

void RegionCatalog::SetLocality(const UUID& id,
                                const decltype(Segment::locality)& locality) {
    auto it = records_.find(id);
    if (it != records_.end())
        records_.modify(
            it, [&](MountedRegion& r) { r.segment.locality = locality; });
}
void RegionCatalog::Clear() { records_.clear(); }

const MountedRegion* RegionCatalog::Current(std::string_view name) const {
    const MountedRegion* latest = nullptr;
    auto [first, last] = records_.get<1>().equal_range(name);
    for (; first != last; ++first) {
        if (!latest || first->mount_order > latest->mount_order)
            latest = &*first;
    }
    return latest;
}

std::optional<UUID> RegionCatalog::FindOwnerClientId(
    std::string_view name) const {
    const auto* current = Current(name);
    return current ? std::optional<UUID>(current->client_id) : std::nullopt;
}

}  // namespace mooncake
