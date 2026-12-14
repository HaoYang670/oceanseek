/** Copyright (c) 2026 OceanBase
 * SPDX-License-Identifier: Apache-2.0
 */
#include "share/vector_type/ob_sirius_host_batch.h"
#include "cuda/vss/brute_force_search.hpp"
#include "sirius_row_cosine.h"

#include <rmm/cuda_device.hpp>
#include <rmm/cuda_stream.hpp>
#include <rmm/device_buffer.hpp>

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <functional>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace {
thread_local char last_error[1024];
std::mutex budget_mutex;
size_t charged_bytes = 0, charged_relations = 0;
#ifndef SIRIUS_BENCH_RESIDENT_GIB
#define SIRIUS_BENCH_RESIDENT_GIB 1
#endif
static_assert(SIRIUS_BENCH_RESIDENT_GIB >= 1 && SIRIUS_BENCH_RESIDENT_GIB <= 64);
constexpr size_t process_bytes = size_t{SIRIUS_BENCH_RESIDENT_GIB} << 30;
constexpr size_t process_relations = 64;

struct InvalidVector : std::invalid_argument {
  explicit InvalidVector(char const* reason = "cosine requires finite nonzero vectors")
    : std::invalid_argument(reason) {}
};

void check(cudaError_t status)
{
  if (status != cudaSuccess) { throw std::runtime_error(cudaGetErrorString(status)); }
}

template <typename F>
int call(F operation) noexcept
{
  last_error[0] = '\0';
  try {
    operation();
    return 0;
  } catch (InvalidVector const& e) {
    std::snprintf(last_error, sizeof(last_error), "%s", e.what());
    return SIRIUS_HOST_INVALID_VECTOR;
  } catch (std::exception const& e) {
    std::snprintf(last_error, sizeof(last_error), "%s", e.what());
  } catch (...) {
    std::snprintf(last_error, sizeof(last_error), "unknown resident relation failure");
  }
  return 1;
}

// Charge persistent coordinates, signed IDs and cuVS's per-row norm before allocating.
// The handle limit bounds per-relation CUDA resources, including empty relations.
struct Reservation {
  size_t bytes;
  explicit Reservation(size_t charge) : bytes(charge)
  {
    std::lock_guard lock(budget_mutex);
    if (bytes > process_bytes - charged_bytes || charged_relations == process_relations) {
      throw std::length_error("resident relation process capacity exceeded");
    }
    charged_bytes += bytes;
    ++charged_relations;
  }
  ~Reservation()
  {
    std::lock_guard lock(budget_mutex);
    charged_bytes -= bytes;
    --charged_relations;
  }
};

struct Relation {
  Reservation charge;
  rmm::cuda_device_id device;
  rmm::cuda_stream stream;
  raft::device_resources resources{stream};
  rmm::device_buffer vectors;
  rmm::device_buffer invalid_flag{sizeof(int), stream};
  std::vector<int64_t> ids;
  int64_t dims, loaded = 0;
  bool ready = false;
  std::optional<sirius::vss::brute_force_index> index;
  // RAFT and the CUDA stream are shared by simultaneous readers of this corpus.
  std::mutex search_mutex;

  Relation(int64_t rows, int64_t d)
    : charge(rows * (sizeof(float) * d + sizeof(int64_t) + sizeof(float))),
      vectors(rows * d * sizeof(float), stream), ids(rows), dims(d) {}
  auto data() { return static_cast<float*>(vectors.data()); }
  int64_t size() const { return static_cast<int64_t>(ids.size()); }
};

// Even on a partial enqueue failure, borrowed host buffers remain live until
// their stream finishes. The success path reports synchronization errors.
struct Completion {
  cudaStream_t stream;
  bool done = false;
  void finish()
  {
    check(cudaStreamSynchronize(stream));
    done = true;
  }
  ~Completion() { if (!done) { (void)cudaStreamSynchronize(stream); } }
};

Relation& get(void* handle)
{
  if (!handle) { throw std::invalid_argument("null resident relation"); }
  return *static_cast<Relation*>(handle);
}

// Uploaders own the relation until finalize. Subsequent host-probe uploads
// reuse the flag and stream under search_mutex. Reject the whole span before
// publishing its IDs so a failed upload can be retried at the same offset.
void upload_vectors(Relation& relation, float* destination, float const* input, int64_t rows)
{
  const auto stream = relation.stream.value();
  auto* flag = static_cast<int*>(relation.invalid_flag.data());
  int invalid = 0;
  Completion completion{stream};
  check(cudaMemsetAsync(flag, 0, sizeof(invalid), stream));
  check(cudaMemcpyAsync(destination, input, rows * relation.dims * sizeof(float),
                        cudaMemcpyHostToDevice, stream));
  check(launch_prepare_cosine_rows(destination, rows, relation.dims, flag, stream));
  check(cudaMemcpyAsync(&invalid, flag, sizeof(invalid), cudaMemcpyDeviceToHost, stream));
  completion.finish();
  if (invalid) { throw InvalidVector(); }
}

int64_t join_width(Relation const& corpus, int64_t nq, int64_t k)
{
  if (!corpus.ready || nq < 0 || nq > SIRIUS_RESIDENT_MAX_PROBES || k < 1 || k > 64) {
    throw std::invalid_argument("invalid resident join shape or unfinalized corpus");
  }
  return std::min(k, corpus.size());
}

void search(Relation& c, float const* probes, bool host_probes, int64_t const* probe_ids,
            int64_t nq, int64_t k, int64_t* out_probe_ids, int64_t* ids, float* distances)
{
  std::lock_guard lock(c.search_mutex);
  rmm::cuda_set_device_raii guard(c.device);
  rmm::device_buffer uploaded;
  if (host_probes) {
    uploaded = rmm::device_buffer(nq * c.dims * sizeof(float), c.stream);
    upload_vectors(c, static_cast<float*>(uploaded.data()), probes, nq);
    probes = static_cast<float const*>(uploaded.data());
  }
  // An empty corpus still validates host probes and permits null outputs.
  if (!k) { return; }
  if (!out_probe_ids || !ids || !distances) { throw std::invalid_argument("null resident join output"); }
  Completion completion{c.stream.value()};
  auto const view = raft::make_device_matrix_view(probes, nq, c.dims);
  auto result = sirius::vss::brute_force_knn(c.resources, *c.index, view, k);
  auto const count = nq * k;
  check(cudaMemcpyAsync(ids, result.neighbors->view().data<int64_t>(), count * sizeof(*ids),
                        cudaMemcpyDeviceToHost, completion.stream));
  check(cudaMemcpyAsync(distances, result.distances->view().data<float>(), count * sizeof(*distances),
                        cudaMemcpyDeviceToHost, completion.stream));
  completion.finish();

  std::pair<float, int64_t> winners[64];
  for (int64_t q = 0; q < nq; ++q) {
    for (int64_t j = 0; j < k; ++j) {
      auto const i = q * k + j;
      if (ids[i] < 0 || ids[i] >= c.size() || !std::isfinite(distances[i])) {
        throw std::runtime_error("invalid Sirius resident search output");
      }
      winners[j] = {std::clamp(distances[i], 0.0f, 2.0f), c.ids[ids[i]]};
    }
    std::sort(winners, winners + k);
    for (int64_t j = 0; j < k; ++j) {
      distances[q * k + j] = winners[j].first;
      ids[q * k + j] = winners[j].second;
    }
  }
  if (out_probe_ids != probe_ids) { std::copy_n(probe_ids, nq, out_probe_ids); }
}
} // namespace

extern "C" char const* sirius_resident_error() noexcept { return last_error; }

extern "C" int sirius_resident_create(int64_t rows, int64_t dims, void** handle) noexcept
{
  return call([&] {
    if (!handle) { throw std::invalid_argument("null resident relation output"); }
    *handle = nullptr;
    if (rows < 0 || rows > std::numeric_limits<int32_t>::max() || dims < 1 || dims > 16384) {
      throw std::invalid_argument("invalid resident relation shape");
    }
    *handle = new Relation(rows, dims);
  });
}

extern "C" int sirius_resident_upload(void* handle, int64_t first, int64_t count,
                                      int64_t const* ids, float const* vectors) noexcept
{
  return call([&] {
    auto& r = get(handle);
    if (r.ready || first != r.loaded || count < 0 || count > r.size() - r.loaded) {
      throw std::invalid_argument("invalid resident upload range");
    }
    if (count == 0) { return; }
    if (!ids || !vectors) { throw std::invalid_argument("null resident upload"); }
    if ((first > 0 && r.ids[first - 1] >= ids[0]) ||
        std::adjacent_find(ids, ids + count, std::greater_equal<int64_t>{}) != ids + count) {
      throw std::invalid_argument("resident relation requires ascending unique signed IDs");
    }
    rmm::cuda_set_device_raii guard(r.device);
    upload_vectors(r, r.data() + first * r.dims, vectors, count);
    std::copy_n(ids, count, r.ids.begin() + first);
    // Partial uploads never advance the publication boundary. Retrying from first
    // overwrites all uncommitted rows before they can be searched.
    r.loaded += count;
  });
}

extern "C" int sirius_resident_finalize(void* handle) noexcept
{
  return call([&] {
    auto& r = get(handle);
    if (r.ready || r.loaded != r.size()) { throw std::invalid_argument("incomplete or finalized resident relation"); }
    if (r.size()) {
      rmm::cuda_set_device_raii guard(r.device);
      auto const view = raft::make_device_matrix_view(static_cast<float const*>(r.data()), r.size(), r.dims);
      Completion completion{r.stream.value()};
      auto index = sirius::vss::brute_force_build(r.resources, view, cuvs::distance::DistanceType::CosineExpanded);
      completion.finish();
      r.index.emplace(std::move(index));
    }
    r.ready = true;
  });
}

extern "C" int sirius_resident_join(void* probe_handle, void* corpus_handle, int64_t offset,
                                    int64_t nq, int64_t k, int64_t* probe_ids,
                                    int64_t* ids, float* distances) noexcept
{
  return call([&] {
    auto& p = get(probe_handle);
    auto& c = get(corpus_handle);
    k = join_width(c, nq, k);
    if (!p.ready || p.dims != c.dims || p.device != c.device ||
        offset < 0 || offset > p.size() || nq > p.size() - offset) {
      throw std::invalid_argument("invalid resident probe relation or range");
    }
    if (nq && k) {
      search(c, p.data() + offset * p.dims, false, p.ids.data() + offset,
             nq, k, probe_ids, ids, distances);
    }
  });
}

extern "C" int sirius_resident_join_host(void* corpus_handle, int64_t const* probe_ids,
                                         float const* vectors, int64_t nq, int64_t k,
                                         int64_t* out_probe_ids, int64_t* ids, float* distances) noexcept
{
  return call([&] {
    auto& c = get(corpus_handle);
    k = join_width(c, nq, k);
    if (!nq) { return; }
    if (!probe_ids || !vectors) { throw std::invalid_argument("null live probe batch"); }
    const auto end = probe_ids + nq;
    if (std::adjacent_find(probe_ids, end, std::greater_equal<int64_t>{}) != end) {
      // The common sequential-ID case needs no scratch. For arbitrary IDs,
      // sort a copy so the result still follows the caller's original order.
      std::vector<int64_t> ordered_ids(probe_ids, end);
      std::sort(ordered_ids.begin(), ordered_ids.end());
      if (std::adjacent_find(ordered_ids.begin(), ordered_ids.end()) != ordered_ids.end()) {
        throw InvalidVector("live probe IDs must be unique");
      }
    }
    search(c, vectors, true, probe_ids, nq, k, out_probe_ids, ids, distances);
  });
}

extern "C" void sirius_resident_destroy(void* handle) noexcept
{
  if (handle) {
    auto* r = static_cast<Relation*>(handle);
    rmm::cuda_set_device_raii guard(r->device);
    delete r;
  }
}
