/** Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once

#include <stdint.h>

// The batch ABI distinguishes invalid cosine input from CUDA/runtime failures.
enum { SIRIUS_HOST_INVALID_VECTOR = 2 };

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
void sirius_host_destroy(void *context) noexcept;
}
