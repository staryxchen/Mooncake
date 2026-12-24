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

// Unit and fake-verbs tests for RdmaRegistrationLease and mid-flight
// unregisterLocalMemory draining (#5481). Interposes ibv_reg_mr / ibv_dereg_mr
// so every test runs deterministically without RDMA hardware.

#include <gtest/gtest.h>
#include <sys/mman.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>
#include <vector>

#include "config.h"
#include "error.h"
#include "rdma_test_peers.h"
#include "transport/rdma_transport/rdma_registration_lease.h"
#include "transport/rdma_transport/rdma_slice_pool.h"
#include "transport/rdma_transport/rdma_transport.h"
#include "transport/transport.h"

namespace {
std::atomic<int> registered_regions{0};
std::atomic<int> next_lkey{100};
std::atomic<bool> fail_next_dereg{false};
ibv_pd test_pd{};

bool cleanup_saw_published_completion = false;
}  // namespace

#undef ibv_reg_mr
extern "C" ibv_mr *ibv_reg_mr(ibv_pd *, void *addr, size_t length, int) {
    auto *mr = new ibv_mr{};
    mr->addr = addr;
    mr->length = length;
    mr->lkey = static_cast<uint32_t>(next_lkey.fetch_add(1));
    mr->rkey = mr->lkey + 1000;
    registered_regions.fetch_add(1);
    return mr;
}

extern "C" ibv_mr *ibv_reg_mr_iova2(ibv_pd *pd, void *addr, size_t length,
                                    uint64_t, unsigned int access) {
    return ibv_reg_mr(pd, addr, length, static_cast<int>(access));
}

extern "C" int ibv_dereg_mr(ibv_mr *mr) {
    if (fail_next_dereg.exchange(false)) {
        return EBUSY;
    }
    registered_regions.fetch_sub(1);
    delete mr;
    return 0;
}

namespace mooncake {
namespace {

bool waitForDraining(
    const RdmaRegistrationLease &lease,
    std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (lease.isDraining()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return lease.isDraining();
}

TEST(RdmaRegistrationLeaseTest, DrainWaitsForInflightThenKeepsDraining) {
    auto lease = RdmaRegistrationLease::create();
    ASSERT_TRUE(lease->tryAcquire());
    EXPECT_EQ(lease->inflight(), 1u);

    std::atomic<int> drain_rc{-1};
    std::thread drainer(
        [&] { drain_rc.store(lease->drain(/*timeout_ms=*/5000)); });
    ASSERT_TRUE(waitForDraining(*lease));

    EXPECT_FALSE(lease->tryAcquire());

    lease->release();
    drainer.join();
    EXPECT_EQ(drain_rc.load(), 0);
    EXPECT_TRUE(lease->isDraining());
    EXPECT_EQ(lease->inflight(), 0u);
    EXPECT_FALSE(lease->tryAcquire());
}

TEST(RdmaRegistrationLeaseTest, DrainTimeoutRestoresGate) {
    auto lease = RdmaRegistrationLease::create();
    ASSERT_TRUE(lease->tryAcquire());

    EXPECT_EQ(lease->drain(/*timeout_ms=*/20), ERR_BATCH_BUSY);
    EXPECT_FALSE(lease->isDraining());
    EXPECT_EQ(lease->inflight(), 1u);

    ASSERT_TRUE(lease->tryAcquire());
    EXPECT_EQ(lease->inflight(), 2u);
    lease->release();
    lease->release();

    EXPECT_EQ(lease->drain(/*timeout_ms=*/100), 0);
    EXPECT_TRUE(lease->isDraining());
}

TEST(RdmaRegistrationLeaseTest, SecondDrainFailsFastAndKeepsFirstDraining) {
    auto lease = RdmaRegistrationLease::create();
    ASSERT_TRUE(lease->tryAcquire());

    std::atomic<int> first_rc{-1};
    std::thread first(
        [&] { first_rc.store(lease->drain(/*timeout_ms=*/5000)); });
    ASSERT_TRUE(waitForDraining(*lease));

    // A second concurrent drain must fail fast without clearing the first
    // drainer's gate.
    EXPECT_EQ(lease->drain(/*timeout_ms=*/5000), ERR_BATCH_BUSY);
    EXPECT_TRUE(lease->isDraining());

    lease->release();
    first.join();
    EXPECT_EQ(first_rc.load(), 0);
    EXPECT_TRUE(lease->isDraining());
}

TEST(RdmaRegistrationLeaseTest, AbandonDrainRestoresSubmitsAndAllowsRetry) {
    auto lease = RdmaRegistrationLease::create();
    ASSERT_EQ(lease->drain(/*timeout_ms=*/100), 0);
    EXPECT_TRUE(lease->isDraining());

    lease->abandonDrain();
    EXPECT_FALSE(lease->isDraining());
    ASSERT_TRUE(lease->tryAcquire());

    std::atomic<int> retry_rc{-1};
    std::thread retry(
        [&] { retry_rc.store(lease->drain(/*timeout_ms=*/5000)); });
    ASSERT_TRUE(waitForDraining(*lease));
    lease->release();
    retry.join();
    EXPECT_EQ(retry_rc.load(), 0);
}

TEST(RdmaRegistrationLeaseTest,
     ReleaseDrainOwnershipKeepsGateClosedAndAllowsRetry) {
    auto lease = RdmaRegistrationLease::create();
    ASSERT_EQ(lease->drain(/*timeout_ms=*/100), 0);
    EXPECT_TRUE(lease->isDraining());

    // After a partial ibv_dereg_mr failure, submits must stay rejected while
    // a retry of unregisterLocalMemory can still re-enter drain().
    lease->releaseDrainOwnership();
    EXPECT_TRUE(lease->isDraining());
    EXPECT_FALSE(lease->tryAcquire());

    EXPECT_EQ(lease->drain(/*timeout_ms=*/100), 0);
    EXPECT_TRUE(lease->isDraining());
}

TEST(RdmaRegistrationLeaseTest, LateReleaseAfterOwnerDestroyedIsSafe) {
    RdmaRegistrationLease *raw = nullptr;
    {
        auto lease = RdmaRegistrationLease::create();
        ASSERT_TRUE(lease->tryAcquire());
        raw = lease.get();
    }
    // Owner shared_ptr is gone, but the active inflight count keeps the lease
    // alive until release() drops it to 0 and deletes it (ASan/LSan-clean).
    raw->release();
}

TEST(RdmaRegistrationLeaseTest, BufferDescEqualityIgnoresLocalLease) {
    TransferMetadata::BufferDesc a;
    a.name = "cpu:0";
    a.addr = 0x1000;
    a.length = 4096;
    a.lkey = {1};
    a.rdma_lease = RdmaRegistrationLease::create();

    TransferMetadata::BufferDesc b = a;
    b.rdma_lease = RdmaRegistrationLease::create();
    EXPECT_EQ(a, b);
    b.rdma_lease.reset();
    EXPECT_EQ(a, b);
}

TEST(RdmaSliceCleanupOrderTest, CleanupRunsBeforeSuccessAndFailedPublish) {
    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.task = &task;
    slice.length = 8;

    cleanup_saw_published_completion = false;
    slice.cleanup_callback = [](Transport::Slice *released) {
        auto *t = released->task.load(std::memory_order_acquire);
        const uint64_t succ =
            __atomic_load_n(&t->success_slice_count, __ATOMIC_ACQUIRE);
        const uint64_t done =
            __atomic_load_n(&t->completion_state, __ATOMIC_ACQUIRE) &
            Transport::Slice::kCompletionDoneMask;
        cleanup_saw_published_completion = (succ != 0 || done != 0);
    };
    slice.markSuccess();
    EXPECT_FALSE(cleanup_saw_published_completion);
    EXPECT_EQ(slice.cleanup_callback, nullptr);
    EXPECT_EQ(__atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE), 1u);

    Transport::TransferTask fail_task;
    __atomic_store_n(&fail_task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice fail_slice{};
    fail_slice.task = &fail_task;
    fail_slice.length = 8;

    cleanup_saw_published_completion = false;
    fail_slice.cleanup_callback = [](Transport::Slice *released) {
        auto *t = released->task.load(std::memory_order_acquire);
        const uint64_t failed =
            __atomic_load_n(&t->failed_slice_count, __ATOMIC_ACQUIRE);
        const uint64_t done =
            __atomic_load_n(&t->completion_state, __ATOMIC_ACQUIRE) &
            Transport::Slice::kCompletionDoneMask;
        cleanup_saw_published_completion = (failed != 0 || done != 0);
    };
    fail_slice.markFailed();
    EXPECT_FALSE(cleanup_saw_published_completion);
    EXPECT_EQ(fail_slice.cleanup_callback, nullptr);
    EXPECT_EQ(__atomic_load_n(&fail_task.failed_slice_count, __ATOMIC_ACQUIRE),
              1u);
}

TEST(RdmaSliceCleanupOrderTest, CleanupRunsBeforeMarkSuccessBatchPublish) {
    auto batch_desc = std::make_unique<Transport::BatchDesc>();
    batch_desc->id = reinterpret_cast<Transport::BatchID>(batch_desc.get());
    batch_desc->batch_size = 2;
    batch_desc->task_list.resize(2);

    auto lease = RdmaRegistrationLease::create();
    std::vector<Transport::Slice> slices(2);
    std::vector<Transport::Slice *> slice_ptrs;
    cleanup_saw_published_completion = false;

    for (size_t i = 0; i < 2; ++i) {
        auto &task = batch_desc->task_list[i];
        task.batch_id = batch_desc->id;
        __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
        __atomic_store_n(&task.completion_state,
                         Transport::Slice::kCompletionSealBit,
                         __ATOMIC_RELEASE);
        slices[i].task = &task;
        slices[i].length = 64;
        ASSERT_TRUE(
            RdmaTransportTestPeer::acquireSliceLease(&slices[i], lease.get()));
        // Wrap cleanup to verify success_slice_count is still 0 when the
        // lease is released.
        slices[i].cleanup_callback = [](Transport::Slice *released) {
            auto *t = released->task.load(std::memory_order_acquire);
            if (__atomic_load_n(&t->success_slice_count, __ATOMIC_ACQUIRE) !=
                0) {
                cleanup_saw_published_completion = true;
            }
            auto *l =
                static_cast<RdmaRegistrationLease *>(released->cleanup_arg);
            released->cleanup_arg = nullptr;
            if (l) l->release();
        };
        slice_ptrs.push_back(&slices[i]);
    }
    EXPECT_EQ(lease->inflight(), 2u);

    Transport::Slice::markSuccessBatch(slice_ptrs);
    EXPECT_FALSE(cleanup_saw_published_completion);
    EXPECT_EQ(lease->inflight(), 0u);
    for (size_t i = 0; i < 2; ++i) {
        EXPECT_EQ(slices[i].cleanup_callback, nullptr);
        EXPECT_EQ(slices[i].cleanup_arg, nullptr);
        EXPECT_EQ(__atomic_load_n(&batch_desc->task_list[i].success_slice_count,
                                  __ATOMIC_ACQUIRE),
                  1u);
    }
}

class RdmaRegistrationLeaseFakeVerbsTest : public ::testing::Test {
   protected:
    void SetUp() override {
        registered_regions.store(0);
        fail_next_dereg.store(false);
        old_chunk_limit_ = globalConfig().max_mr_size;
        old_parallel_ = globalConfig().parallel_reg_mr;
        globalConfig().parallel_reg_mr = 0;

        metadata_ = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = "lease-fake-verbs";
        desc->protocol = "rdma";
        ASSERT_EQ(metadata_->addLocalSegment(
                      LOCAL_SEGMENT_ID, "lease-fake-verbs", std::move(desc)),
                  0);
        transport_ = std::make_unique<RdmaTransport>();
        RdmaTransportTestPeer::bindMetadata(*transport_, metadata_,
                                            "lease-fake-verbs");
        auto context =
            std::make_shared<RdmaContext>(*transport_, "lease-fake-nic");
        RdmaContextTestPeer::bindProtectionDomain(*context, &test_pd);
        RdmaTransportTestPeer::addContext(*transport_, std::move(context));

        buffer_size_ = static_cast<size_t>(pagesize) * 4;
        buffer_ = mmap(nullptr, buffer_size_, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        ASSERT_NE(buffer_, MAP_FAILED);
    }

    void TearDown() override {
        fail_next_dereg.store(false);
        if (buffer_ != MAP_FAILED) {
            (void)transport_->unregisterLocalMemory(buffer_, false);
            munmap(buffer_, buffer_size_);
            buffer_ = MAP_FAILED;
        }
        transport_.reset();
        EXPECT_EQ(registered_regions.load(), 0);
        globalConfig().max_mr_size = old_chunk_limit_;
        globalConfig().parallel_reg_mr = old_parallel_;
    }

    void *buffer_ = MAP_FAILED;
    size_t buffer_size_ = 0;
    uint64_t old_chunk_limit_ = 0;
    int old_parallel_ = 0;
    std::shared_ptr<TransferMetadata> metadata_;
    std::unique_ptr<RdmaTransport> transport_;
};

TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       UnregisterWaitsForInflightThenDeregisters) {
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, buffer_size_, "cpu:0",
                                              true, false),
              0);
    EXPECT_EQ(registered_regions.load(), 1);

    auto desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(desc, nullptr);
    ASSERT_EQ(desc->buffers.size(), 1u);
    auto lease = desc->buffers[0].rdma_lease;
    ASSERT_NE(lease, nullptr);
    EXPECT_EQ(lease, RdmaTransportTestPeer::findRegistrationLease(*transport_,
                                                                  buffer_));

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.source_addr = buffer_;
    slice.length = 64;
    slice.task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(&slice, lease.get()));
    EXPECT_EQ(lease->inflight(), 1u);

    std::atomic<int> unregister_rc{-1};
    std::thread unregistrar([&] {
        unregister_rc.store(transport_->unregisterLocalMemory(buffer_, false));
    });
    ASSERT_TRUE(waitForDraining(*lease));
    EXPECT_EQ(registered_regions.load(), 1);

    slice.markSuccess();
    unregistrar.join();
    EXPECT_EQ(unregister_rc.load(), 0);
    EXPECT_EQ(registered_regions.load(), 0);
    EXPECT_EQ(
        RdmaTransportTestPeer::findRegistrationLease(*transport_, buffer_),
        nullptr);
}

TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       ChunkedRegistrationSharesSingleLeaseAcrossChunks) {
    globalConfig().max_mr_size = static_cast<uint64_t>(pagesize) * 2;
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, buffer_size_, "cpu:0",
                                              true, false),
              0);
    EXPECT_EQ(registered_regions.load(), 2);

    auto desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(desc->buffers.size(), 2u);
    ASSERT_NE(desc->buffers[0].rdma_lease, nullptr);
    EXPECT_EQ(desc->buffers[0].rdma_lease, desc->buffers[1].rdma_lease);

    auto lease = desc->buffers[1].rdma_lease;
    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice slice{};
    slice.source_addr = static_cast<char *>(buffer_) + pagesize * 2;
    slice.length = 64;
    slice.task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(&slice, lease.get()));

    std::atomic<int> unregister_rc{-1};
    std::thread unregistrar([&] {
        unregister_rc.store(transport_->unregisterLocalMemory(buffer_, false));
    });
    ASSERT_TRUE(waitForDraining(*lease));
    EXPECT_EQ(registered_regions.load(), 2);

    slice.markSuccess();
    unregistrar.join();
    EXPECT_EQ(unregister_rc.load(), 0);
    EXPECT_EQ(registered_regions.load(), 0);
}

// A stale local_segment_desc snapshot taken before unregister + re-register
// still points to the old BufferDesc::rdma_lease (permanently draining), so
// it can never post the old lkey under the new registration's lease.
TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       StaleSnapshotRejectedAfterUnregisterAndReregister) {
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);
    auto stale_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(stale_desc->buffers.size(), 1u);
    auto old_lease = stale_desc->buffers[0].rdma_lease;
    ASSERT_NE(old_lease, nullptr);

    ASSERT_EQ(transport_->unregisterLocalMemory(buffer_, false), 0);
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);

    auto fresh_desc = metadata_->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_EQ(fresh_desc->buffers.size(), 1u);
    auto new_lease = fresh_desc->buffers[0].rdma_lease;
    ASSERT_NE(new_lease, nullptr);
    EXPECT_NE(old_lease, new_lease);

    Transport::Slice stale_slice{};
    EXPECT_FALSE(RdmaTransportTestPeer::acquireSliceLease(&stale_slice,
                                                          old_lease.get()));

    Transport::TransferTask task;
    __atomic_store_n(&task.slice_count, 1, __ATOMIC_RELAXED);
    Transport::Slice fresh_slice{};
    fresh_slice.task = &task;
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(&fresh_slice,
                                                         new_lease.get()));
    fresh_slice.markSuccess();
}

// Partial ibv_dereg_mr failure keeps the draining gate closed so submits
// cannot post against partially-deregistered MRs, while a retry succeeds.
TEST_F(RdmaRegistrationLeaseFakeVerbsTest,
       PartialDeregFailureKeepsGateClosedAndAllowsRetry) {
    ASSERT_EQ(transport_->registerLocalMemory(buffer_, pagesize, "cpu:0", true,
                                              false),
              0);
    auto lease =
        RdmaTransportTestPeer::findRegistrationLease(*transport_, buffer_);
    ASSERT_NE(lease, nullptr);

    fail_next_dereg.store(true);
    EXPECT_NE(transport_->unregisterLocalMemory(buffer_, false), 0);
    EXPECT_TRUE(lease->isDraining());
    EXPECT_FALSE(lease->tryAcquire());

    // Retry must succeed and release the MR and lease entry.
    EXPECT_EQ(transport_->unregisterLocalMemory(buffer_, false), 0);
    EXPECT_EQ(registered_regions.load(), 0);
    EXPECT_EQ(
        RdmaTransportTestPeer::findRegistrationLease(*transport_, buffer_),
        nullptr);
}

TEST_F(RdmaRegistrationLeaseFakeVerbsTest, SlicePoolDeallocateReleasesLease) {
    auto lease = RdmaRegistrationLease::create();
    auto *slice = new Transport::Slice();
    ASSERT_TRUE(RdmaTransportTestPeer::acquireSliceLease(slice, lease.get()));
    EXPECT_EQ(lease->inflight(), 1u);

    RdmaSlicePool::get().deallocate(slice);
    EXPECT_EQ(lease->inflight(), 0u);

    auto *reused = RdmaSlicePool::get().allocate();
    ASSERT_NE(reused, nullptr);
    EXPECT_EQ(reused->cleanup_callback, nullptr);
    EXPECT_EQ(reused->cleanup_arg, nullptr);
    RdmaSlicePool::get().deallocate(reused);
}

}  // namespace
}  // namespace mooncake
