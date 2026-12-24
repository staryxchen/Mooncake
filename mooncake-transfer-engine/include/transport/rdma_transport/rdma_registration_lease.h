// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef RDMA_REGISTRATION_LEASE_H_
#define RDMA_REGISTRATION_LEASE_H_

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>

#include "error.h"

namespace mooncake {

// Per-registration inflight lease for RdmaTransport (#5481).
//
// Attached directly to TransferMetadata::BufferDesc (all chunks of a chunked
// registration share one lease) and indexed by base address in RdmaTransport
// for cold-path unregisterLocalMemory.
//
// Hot path (per Slice in submitTransferTask / completion):
//   - Zero locks and zero extra lookups: submitTransferTask already resolves
//     BufferDesc lock-free via BufferRangeIndex and does one atomic CAS on
//     state_.
//   - release() is a single CAS on the fast path; mu_ is only acquired when
//     draining or after the last shared_ptr owner has dropped its reference.
//
// Lifetime:
//   - Created via create(), which returns a shared_ptr whose custom deleter
//     sets kOwnerReleasedBit. Each active slice holds an implicit reference
//     through inflight in state_. The object deletes itself only once both
//     kOwnerReleasedBit is set and inflight reaches 0, so a late Slice
//     release() after transport/metadata teardown is neither UAF nor a leak.
class RdmaRegistrationLease {
   public:
    static constexpr uint64_t kInflightMask = (uint64_t{1} << 61) - 1;
    static constexpr uint64_t kDrainActiveBit = uint64_t{1} << 61;
    static constexpr uint64_t kDrainingBit = uint64_t{1} << 62;
    static constexpr uint64_t kOwnerReleasedBit = uint64_t{1} << 63;

    static std::shared_ptr<RdmaRegistrationLease> create() {
        auto *raw = new RdmaRegistrationLease();
        return std::shared_ptr<RdmaRegistrationLease>(
            raw, [](RdmaRegistrationLease *p) { p->releaseOwner(); });
    }

    RdmaRegistrationLease(const RdmaRegistrationLease &) = delete;
    RdmaRegistrationLease &operator=(const RdmaRegistrationLease &) = delete;

    // Acquire one inflight lease. Must only be called while the caller holds
    // a shared_ptr to this lease (e.g. via local_segment_desc). Returns false
    // once draining has started.
    bool tryAcquire() {
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if (cur & kDrainingBit) return false;
            if (state_.compare_exchange_weak(cur, cur + 1,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
                return true;
            }
        }
    }

    // Release one inflight lease. Safe to call even after all shared_ptr
    // owners have been destroyed.
    void release() {
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if ((cur & kInflightMask) == 0) return;  // defensive
            if (cur & (kDrainingBit | kOwnerReleasedBit)) break;
            if (state_.compare_exchange_weak(cur, cur - 1,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
                return;
            }
        }
        bool should_delete = false;
        {
            std::lock_guard<std::mutex> lock(mu_);
            cur = state_.load(std::memory_order_acquire);
            for (;;) {
                if ((cur & kInflightMask) == 0) return;
                const uint64_t next = cur - 1;
                if (state_.compare_exchange_weak(cur, next,
                                                 std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
                    if ((next & kInflightMask) == 0) {
                        if (next & kDrainingBit) cv_.notify_all();
                        should_delete = (next & kOwnerReleasedBit) != 0;
                    }
                    break;
                }
            }
        }
        if (should_delete) delete this;
    }

    // Claim the draining gate and wait until inflight == 0 or timeout_ms
    // elapses. Returns ERR_BATCH_BUSY immediately if another unregister
    // already owns the active drain bit, or on timeout (restoring the gate
    // only if it was not already closed before this call).
    int drain(int64_t timeout_ms) {
        bool was_already_draining = false;
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if (cur & kDrainActiveBit) return ERR_BATCH_BUSY;
            was_already_draining = (cur & kDrainingBit) != 0;
            const uint64_t next = cur | kDrainingBit | kDrainActiveBit;
            if (state_.compare_exchange_weak(cur, next,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
                break;
            }
        }

        const auto deadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(timeout_ms < 0 ? 0 : timeout_ms);
        std::unique_lock<std::mutex> lock(mu_);
        if (!cv_.wait_until(lock, deadline, [&] {
                return (state_.load(std::memory_order_acquire) &
                        kInflightMask) == 0;
            })) {
            const uint64_t clear_mask = was_already_draining
                                            ? kDrainActiveBit
                                            : (kDrainingBit | kDrainActiveBit);
            state_.fetch_and(~clear_mask, std::memory_order_acq_rel);
            return ERR_BATCH_BUSY;
        }
        return 0;
    }

    // Hand the draining gate back when unregister failed before touching verbs
    // (all MRs are still intact, so submits and retries may resume).
    void abandonDrain() {
        state_.fetch_and(~(kDrainingBit | kDrainActiveBit),
                         std::memory_order_acq_rel);
    }

    // Release active drain ownership while keeping kDrainingBit closed. Used
    // when ibv_dereg_mr partially failed so submits cannot post against
    // partially-deregistered MRs, while a retry of unregisterLocalMemory can
    // still re-enter drain().
    void releaseDrainOwnership() {
        state_.fetch_and(~kDrainActiveBit, std::memory_order_acq_rel);
    }

    uint64_t inflight() const {
        return state_.load(std::memory_order_acquire) & kInflightMask;
    }

    bool isDraining() const {
        return (state_.load(std::memory_order_acquire) & kDrainingBit) != 0;
    }

   private:
    RdmaRegistrationLease() = default;
    ~RdmaRegistrationLease() = default;

    void releaseOwner() {
        bool should_delete = false;
        {
            std::lock_guard<std::mutex> lock(mu_);
            const uint64_t prev = state_.fetch_or(
                kOwnerReleasedBit | kDrainingBit, std::memory_order_acq_rel);
            should_delete = (prev & kInflightMask) == 0;
        }
        if (should_delete) delete this;
    }

    // Packed state:
    //   bits [0, 61) inflight slice count
    //   bit 61       a drain() call currently owns the gate
    //   bit 62       gate closed: no new tryAcquire() may succeed
    //   bit 63       all shared_ptr owners have released their reference
    std::atomic<uint64_t> state_{0};
    std::mutex mu_;
    std::condition_variable cv_;
};

}  // namespace mooncake

#endif  // RDMA_REGISTRATION_LEASE_H_
