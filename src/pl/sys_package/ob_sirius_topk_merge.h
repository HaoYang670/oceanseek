/**
 * Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#pragma once
#include <algorithm>
#include <cmath>
#include <cstdint>

namespace oceanbase
{
namespace pl
{
struct ObSiriusNeighbor
{
  float distance_;
  int64_t id_;
  bool operator<(const ObSiriusNeighbor &other) const
  {
    return distance_ == other.distance_ ? id_ < other.id_ : distance_ < other.distance_;
  }
};

// best has nq rows with 2*k slots each. The first kept slots contain
// sorted winners from earlier tiles. Tile indices are relative to ids.
inline bool merge_sirius_topk_tile(int64_t nq, int64_t k, int64_t rows, const int64_t *ids,
                                   const int64_t *indices, const float *distances,
                                   ObSiriusNeighbor *best, int64_t &kept)
{
  const int64_t local_k = std::min(k, rows);
  const int64_t next_kept = std::min(k, kept + local_k);
  for (int64_t q = 0; q < nq; ++q) {
    ObSiriusNeighbor *neighbors = best + q * 2 * k;
    for (int64_t j = 0; j < local_k; ++j) {
      const int64_t pos = q * local_k + j;
      if (indices[pos] < 0 || indices[pos] >= rows || !std::isfinite(distances[pos])) {
        return false;
      }
      // OceanSeek cosine distance clamps the normalized dot product to [-1, 1].
      neighbors[kept + j] = {std::clamp(distances[pos], 0.0f, 2.0f), ids[indices[pos]]};
    }
    std::partial_sort(neighbors, neighbors + next_kept, neighbors + kept + local_k);
  }
  kept = next_kept;
  return true;
}
} // namespace pl
} // namespace oceanbase
