#include "segment/region_driver.h"

#include <limits>
#include <map>
#include <utility>

#include "master_metric_manager.h"

namespace mooncake {
namespace {

bool IsValidSpec(const RegionResourceSpec& spec, bool allow_zero = false) {
    return spec.id != UUID{0, 0} && !spec.name.empty() &&
           (allow_zero || spec.base != 0) && spec.size != 0 &&
           spec.base <= std::numeric_limits<uintptr_t>::max() - spec.size;
}

class NativeAllocationCandidate final : public AllocationCandidate {
   public:
    explicit NativeAllocationCandidate(
        std::shared_ptr<BufferAllocatorBase> allocator, ReplicaType medium)
        : AllocationCandidate(std::move(allocator)),
          kind_(medium == ReplicaType::NOF_SSD
                    ? AllocationCandidateKind::NOF
                    : AllocationCandidateKind::NATIVE) {}

    std::unique_ptr<AllocatedBuffer> Allocate(size_t size) const override {
        return registration()->Allocate(size);
    }

    AllocationCandidateKind Kind() const noexcept override { return kind_; }

   private:
    AllocationCandidateKind kind_;
};

class CxlAllocationCandidate final : public AllocationCandidate {
   public:
    CxlAllocationCandidate(std::shared_ptr<BufferAllocatorBase> allocator,
                           std::string binding_name)
        : AllocationCandidate(std::move(allocator)),
          cxl_binding_name_(std::move(binding_name)) {}

    std::unique_ptr<AllocatedBuffer> Allocate(size_t size) const override {
        auto buffer = registration()->Allocate(size);
        if (buffer) {
            buffer->change_to_cxl(cxl_binding_name_);
        }
        return buffer;
    }

    AllocationCandidateKind Kind() const noexcept override {
        return AllocationCandidateKind::CXL;
    }

   private:
    std::string cxl_binding_name_;
};

std::unique_ptr<RegionResource> MakeNativeResource(
    std::shared_ptr<BufferAllocatorBase> allocator, ReplicaType medium) {
    auto candidate = std::make_unique<NativeAllocationCandidate>(
        std::move(allocator), medium);
    return std::make_unique<RegionResource>(std::move(candidate));
}

std::unique_ptr<RegionResource> MakeCxlResource(
    const RegionResourceSpec& spec,
    std::shared_ptr<BufferAllocatorBase> allocator) {
    auto candidate = std::make_unique<CxlAllocationCandidate>(
        std::move(allocator), spec.name);
    return std::make_unique<RegionResource>(std::move(candidate));
}

}  // namespace

RegionResource::RegionResource(
    std::unique_ptr<AllocationCandidate> allocation_candidate)
    : candidate(std::move(allocation_candidate)) {}

struct PreparedRegionResource::State {
    State(RegionDriver& resource_driver, const UUID& id,
          std::unique_ptr<RegionResource> staged_resource,
          std::vector<std::unique_ptr<AllocatedBuffer>> buffers)
        : driver(resource_driver), imported_buffers(std::move(buffers)) {
        ResourceMap staged;
        auto inserted = staged.emplace(id, std::move(staged_resource));
        resource = staged.extract(inserted.first);
    }

    RegionDriver& driver;
    ResourceMap::node_type resource;
    std::vector<std::unique_ptr<AllocatedBuffer>> imported_buffers;
    std::unique_ptr<RegionResource> replaced_resource;
};

PreparedRegionResource::PreparedRegionResource(
    StageKey, RegionDriver& driver, const UUID& id,
    std::unique_ptr<RegionResource> resource,
    std::vector<std::unique_ptr<AllocatedBuffer>> imported_buffers)
    : state_(std::make_unique<State>(driver, id, std::move(resource),
                                     std::move(imported_buffers))) {}

PreparedRegionResource::~PreparedRegionResource() = default;
PreparedRegionResource::PreparedRegionResource(
    PreparedRegionResource&& other) noexcept = default;
PreparedRegionResource& PreparedRegionResource::operator=(
    PreparedRegionResource&& other) noexcept = default;

RegionResource& PreparedRegionResource::resource() const noexcept {
    return *state_->resource.mapped();
}

const std::vector<std::unique_ptr<AllocatedBuffer>>&
PreparedRegionResource::imported_buffers() const noexcept {
    static const std::vector<std::unique_ptr<AllocatedBuffer>> empty;
    return state_ ? state_->imported_buffers : empty;
}

std::vector<std::unique_ptr<AllocatedBuffer>>
PreparedRegionResource::TakeImportedBuffers() {
    return state_ ? std::move(state_->imported_buffers)
                  : std::vector<std::unique_ptr<AllocatedBuffer>>{};
}

void PreparedRegionResource::Commit() noexcept {
    if (!state_ || state_->resource.empty()) {
        return;
    }
    state_->replaced_resource = state_->driver.CommitPrepared(state_->resource);
}

std::unique_ptr<RegionResource> RegionDriver::CommitPrepared(
    ResourceMap::node_type& resource) noexcept {
    auto existing = resources_.extract(resource.key());
    std::unique_ptr<RegionResource> replaced;
    if (!existing.empty()) {
        replaced = std::move(existing.mapped());
    }
    resource.mapped()->active = true;
    resources_.insert(std::move(resource));
    return replaced;
}

RegionResource* RegionDriver::GetResource(const UUID& id) {
    auto it = resources_.find(id);
    return it == resources_.end() ? nullptr : it->second.get();
}

const RegionResource* RegionDriver::GetResource(const UUID& id) const {
    auto it = resources_.find(id);
    return it == resources_.end() ? nullptr : it->second.get();
}

bool RegionDriver::Deactivate(const UUID& id) {
    auto* resource = GetResource(id);
    if (!resource || !resource->active) {
        return false;
    }
    resource->active = false;
    return true;
}

bool RegionDriver::Reactivate(const UUID& id) {
    auto* resource = GetResource(id);
    if (!resource || resource->active) {
        return false;
    }
    resource->active = true;
    return true;
}

bool RegionDriver::Erase(const UUID& id) {
    auto node = resources_.extract(id);
    if (node.empty()) return false;
    node.mapped()->candidate->registration()->Invalidate();
    return true;
}

PreparedRegionResource RegionDriver::Stage(
    const UUID& id, std::unique_ptr<RegionResource> resource,
    std::vector<std::unique_ptr<AllocatedBuffer>> imported_buffers) {
    return PreparedRegionResource(StageKey{}, *this, id, std::move(resource),
                                  std::move(imported_buffers));
}

tl::expected<RestoredBufferAllocator, ErrorCode> NativeRegionDriver::Open(
    const RegionResourceSpec& spec,
    const std::vector<LiveAllocation>& live) const {
    if (!IsValidSpec(spec, medium_ == ReplicaType::NOF_SSD) ||
        (medium_ == ReplicaType::NOF_SSD) !=
            (spec.transport_protocol == "nvmeof"))
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    if (live.empty()) {
        auto allocator = CreateBufferAllocator(
            *allocator_type(), spec.name, spec.base, spec.size,
            spec.transport_endpoint, spec.transport_protocol, medium_);
        if (!allocator) return tl::make_unexpected(allocator.error());
        return RestoredBufferAllocator{std::move(*allocator), {}};
    }
    return ImportBufferAllocator(*allocator_type(), spec.name, spec.base,
                                 spec.size, spec.transport_endpoint,
                                 spec.transport_protocol, live, medium_);
}

tl::expected<PreparedRegionResource, ErrorCode> NativeRegionDriver::PrepareOpen(
    const RegionResourceSpec& spec,
    const std::vector<LiveAllocation>& live_allocations) {
    auto opened = Open(spec, live_allocations);
    if (!opened) return tl::make_unexpected(opened.error());
    return Stage(spec.id,
                 MakeNativeResource(std::move(opened->allocator), medium_),
                 std::move(opened->buffers));
}

tl::expected<PreparedRegionResource, ErrorCode>
NativeRegionDriver::PrepareAdopt(
    const RegionResourceSpec& spec,
    std::shared_ptr<BufferAllocatorBase> allocator) {
    if (!IsValidSpec(spec, medium_ == ReplicaType::NOF_SSD) || !allocator ||
        allocator->getSegmentName() != spec.name ||
        allocator->getTransportEndpoint() != spec.transport_endpoint ||
        allocator->getTransportProtocol() != spec.transport_protocol ||
        allocator->base() != spec.base || allocator->capacity() != spec.size) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return Stage(spec.id, MakeNativeResource(std::move(allocator), medium_));
}

CxlRegionDriver::CxlRegionDriver(
    std::shared_ptr<BufferAllocatorBase> global_allocator)
    : global_allocator_(std::move(global_allocator)) {
    MasterMetricManager::instance().inc_total_mem_capacity(
        global_allocator_->getSegmentName(), global_allocator_->capacity());
}

CxlRegionDriver::~CxlRegionDriver() {
    const std::string name = global_allocator_->getSegmentName();
    auto& metrics = MasterMetricManager::instance();
    metrics.dec_total_mem_capacity(name, global_allocator_->capacity());
    if (metrics.get_segment_total_mem_capacity(name) == 0) {
        metrics.remove_segment_metrics(name);
    }
}

tl::expected<PreparedRegionResource, ErrorCode> CxlRegionDriver::PrepareOpen(
    const RegionResourceSpec& spec,
    const std::vector<LiveAllocation>& live_allocations) {
    if (!live_allocations.empty()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (spec.id == UUID{0, 0} || spec.name.empty() || spec.size == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return Stage(spec.id, MakeCxlResource(spec, global_allocator_));
}

tl::expected<PreparedRegionResource, ErrorCode> CxlRegionDriver::PrepareAdopt(
    const RegionResourceSpec& spec,
    std::shared_ptr<BufferAllocatorBase> allocator) {
    (void)spec;
    (void)allocator;
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
}

tl::expected<RegionDriverRegistry, ErrorCode> CreateRegionDrivers(
    const RegionDriverConfig& config) {
    RegionDriverRegistry drivers;
    drivers.emplace(
        RegionKind::HOST_MEMORY,
        std::make_unique<NativeRegionDriver>(config.memory_allocator));
    drivers.emplace(RegionKind::NOF,
                    std::make_unique<NoFRegionDriver>(config.memory_allocator));
    if (config.cxl) {
        auto allocator = CreateBufferAllocator(
            BufferAllocatorType::CACHELIB, config.cxl->path, DEFAULT_CXL_BASE,
            config.cxl->size, config.cxl->path, "cxl");
        if (!allocator) {
            return tl::make_unexpected(allocator.error());
        }
        drivers.emplace(RegionKind::CXL, std::make_unique<CxlRegionDriver>(
                                             std::move(*allocator)));
    }
    return drivers;
}

tl::expected<std::vector<LiveAllocation>, ErrorCode> BuildRegionLiveAllocations(
    const RegionResourceSpec& spec,
    std::span<const AllocatedBuffer::Descriptor> descriptors) {
    if (!IsValidSpec(spec, spec.transport_protocol == "nvmeof")) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const uintptr_t end = spec.base + spec.size;
    std::vector<LiveAllocation> allocations;
    allocations.reserve(descriptors.size());
    for (const auto& descriptor : descriptors) {
        if (descriptor.transport_endpoint_ != spec.transport_endpoint ||
            descriptor.size_ == 0 || descriptor.buffer_address_ < spec.base ||
            descriptor.buffer_address_ >= end ||
            descriptor.size_ > end - descriptor.buffer_address_) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        allocations.push_back(
            {descriptor.buffer_address_ - spec.base, descriptor.size_});
    }
    return allocations;
}

}  // namespace mooncake
