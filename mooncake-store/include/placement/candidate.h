#pragma once

#include <cstddef>
#include <memory>
#include <utility>

#include "segment_allocator_registration.h"

namespace mooncake {

enum class AllocationCandidateKind {
    NATIVE = 0,
    CXL,
    NOF,
};

inline constexpr size_t kAllocationCandidateKindCount =
    static_cast<size_t>(AllocationCandidateKind::NOF) + 1;

// A stable allocation endpoint published to PlacementIndex. RegionResource
// owns the candidate and must outlive every placement reference to it.
class AllocationCandidate {
   public:
    virtual ~AllocationCandidate() = default;

    virtual std::unique_ptr<AllocatedBuffer> Allocate(size_t size) const = 0;
    virtual AllocationCandidateKind Kind() const noexcept = 0;

    size_t Capacity() const { return allocator_handle()->capacity(); }
    size_t Used() const { return allocator_handle()->size(); }

    const std::shared_ptr<BufferAllocatorBase>& allocator_handle()
        const noexcept {
        return registration_->GetAllocator();
    }

    const std::shared_ptr<SegmentAllocatorRegistration>& registration() const {
        return registration_;
    }

    void BindSession(const ClientSessionSharedPtr& session, bool active) {
        if (session != registration_->GetClientSession()) {
            registration_ = registration_->ReplaceClientSession(
                session, allocator_handle(), active);
        }
    }

    void ReplaceRegistration(
        std::shared_ptr<SegmentAllocatorRegistration> next) {
        registration_ = std::move(next);
    }

   protected:
    explicit AllocationCandidate(std::shared_ptr<BufferAllocatorBase> allocator)
        : registration_(std::make_shared<SegmentAllocatorRegistration>(
              std::move(allocator), SegmentLifetime(nullptr))) {}

    BufferAllocatorBase& allocator() const noexcept {
        return *allocator_handle();
    }

   private:
    std::shared_ptr<SegmentAllocatorRegistration> registration_;
};

}  // namespace mooncake
