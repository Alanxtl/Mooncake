#pragma once

#include "segment/status.h"
#include "types.h"

namespace mooncake {
struct MountedNoFSegmentSnapshot {
    UUID segment_id;
    UUID client_id;
    NoFSegment segment;
    SegmentStatus status;
    uint64_t generation{0};
};

/**
 * @brief Stream operator for MountedNoFSegmentSnapshot
 */
inline std::ostream& operator<<(
    std::ostream& os, const MountedNoFSegmentSnapshot& snapshot) noexcept {
    os << "{segment_id=" << snapshot.segment_id
       << ", client_id=" << snapshot.client_id
       << ", segment.id=" << snapshot.segment.id
       << ", segment.name=" << snapshot.segment.name
       << ", segment.base=" << snapshot.segment.base
       << ", segment.size=" << snapshot.segment.size
       << ", segment.te_endpoint=" << snapshot.segment.te_endpoint
       << ", status=" << snapshot.status << "}";
    return os;
}

}  // namespace mooncake
