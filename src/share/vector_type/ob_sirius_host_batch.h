/** Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include <stdint.h>

// The batch ABI distinguishes invalid cosine input from CUDA/runtime failures.
enum { SIRIUS_HOST_INVALID_VECTOR = 2 };

// Aggregated over successful scatter searches in a single context. Byte counts
// sum new CUDA registrations (page-rounded, excluding reuse). Gaps count untouched host pages
// between consecutive ranges within the same batch (the gap pages stay unpinned).
struct SiriusHostBatchStats {
  uint64_t batches, registrations, registered_bytes;
  uint64_t map_ns, compute_sync_ns, unmap_ns, lock_wait_ns;
  uint64_t gap_1_page, gap_2_pages, gap_3_4_pages, gap_5_plus_pages;
};

struct SiriusHostLeaseStats {
  // Range counts. active_bytes/peak_bytes measure registrations persisting
  // between searches. release_ns measures explicit release, including its lock.
  uint64_t retained_new, reused_ranges, evicted, released, active_bytes, peak_bytes, release_ns;
};

// The synchronous search borrows a row-major FP32 tile until it returns.
extern "C" {
const char *sirius_host_error() noexcept;
int sirius_host_create(const float *queries, int64_t nq, int64_t dims, int64_t k,
                       void **context) noexcept;
int sirius_host_search(void *context, const float *rows, int64_t nrows,
                       int64_t *indices, float *distances) noexcept;
// Borrows exactly dims * sizeof(float) bytes of native little-endian FP32, even if unaligned.
int sirius_host_search_row(void *context, const void *row, int64_t *indices, float *distances) noexcept;
// Borrows one stable executor batch. Each row has dims * sizeof(float) readable bytes.
// The caller supplies trusted native addresses and signed document IDs. Results are
// [nq, min(k,nrows)] indices into rows, ordered by (FP32 cosine distance, document ID).
// Bounded to 4096 rows, 128 probes, 16384 dimensions and k <= 64.
int sirius_host_search_rows(void *context, const void *const *rows, const int64_t *ids,
                            int64_t nrows, int64_t *indices, float *distances) noexcept;
// Trusted cursor owner only. A nonzero retainable[i] certifies that every host
// page touched by rows[i] remains backed through release_pages. Each call reads
// the current row bytes synchronously. A null mask certifies no pages. At most
// 16 MiB of registrations persist between calls, independently for each context.
int sirius_host_search_leased_rows(void *context, const void *const *rows, const int64_t *ids,
                                   const uint8_t *retainable, int64_t nrows,
                                   int64_t *indices, float *distances) noexcept;
int sirius_host_release_pages(void *context) noexcept;
int sirius_host_lease_stats(void *context, SiriusHostLeaseStats *stats) noexcept;
int sirius_host_batch_stats(void *context, SiriusHostBatchStats *stats) noexcept;
void sirius_host_destroy(void *context) noexcept;
}

// Immutable resident relations. The trusted owner serializes create/upload/finalize,
// publishes only finalized handles, and keeps both handles alive throughout each join.
// Pinning accepts ascending unique signed IDs and row-major finite, nonzero FP32 vectors.
// All calls are synchronous. The host input of each upload may be released on return.
enum { SIRIUS_RESIDENT_MAX_PROBES = 1024 };
extern "C" {
const char *sirius_resident_error() noexcept;
int sirius_resident_create(int64_t nrows, int64_t dims, void **relation) noexcept;
int sirius_resident_upload(void *relation, int64_t first, int64_t count,
                           const int64_t *ids, const float *vectors) noexcept;
int sirius_resident_finalize(void *relation) noexcept;
// Search nq consecutive probes in primary-key order. Outputs are nq probe IDs and
// [nq, min(k,corpus_rows)] document IDs and cosine distances. Any document tied at
// the kth boundary is eligible. All output pointers may be null for an empty join.
int sirius_resident_join(void *probes, void *corpus, int64_t offset, int64_t nq, int64_t k,
                         int64_t *probe_ids, int64_t *ids, float *distances) noexcept;
// Upload one fresh row-major probe batch and search a finalized resident corpus.
// Input IDs may be in any order and must be distinct. The output retains that order.
// Duplicate IDs or invalid coordinates return SIRIUS_HOST_INVALID_VECTOR. Empty
// corpora still validate all inputs and allow null outputs. An empty batch allows
// null input and output pointers. All host buffers are borrowed for this call.
int sirius_resident_join_host(void *corpus, const int64_t *probe_ids, const float *probe_vectors,
                              int64_t nq, int64_t k, int64_t *out_probe_ids,
                              int64_t *out_doc_ids, float *out_distances) noexcept;
void sirius_resident_destroy(void *relation) noexcept;
}
