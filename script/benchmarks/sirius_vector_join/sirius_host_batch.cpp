// Synchronous native scan bridge. Callers serialize access to a context on its CUDA device.
#include "cuda/vss/brute_force_search.hpp"
#include "sirius_row_cosine.h"
#include "share/vector_type/ob_sirius_host_batch.h"

#include <cuvs/selection/select_k.hpp>
#include <rmm/cuda_stream.hpp>
#include <rmm/device_buffer.hpp>

#include <cuda_runtime_api.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <mutex>
#include <numeric>
#include <stdexcept>
#include <string>
#include <vector>
#include <unistd.h>

namespace {
thread_local char last_error[1024];
// Two executor batches, even from separate sessions, can share an allocator page.
// Serialize our register-through-unregister intervals. CUDA rejects foreign
// registrations, which are never adopted or unregistered by this bridge.
std::mutex registration_mutex;

struct InvalidVector : std::invalid_argument {
  InvalidVector() : std::invalid_argument("cosine requires finite nonzero vectors") {}
};

void check(cudaError_t status, char const* operation)
{
  if (status != cudaSuccess) {
    // A rejected registration sets the thread's last CUDA error. Consume the
    // handled status so a subsequent successful launch can be checked normally.
    (void)cudaGetLastError();
    throw std::runtime_error(std::string{operation} + ": " + cudaGetErrorString(status));
  }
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
    std::snprintf(last_error, sizeof(last_error), "unknown C++ exception");
  }
  return 1;
}

void check_extent(int64_t value)
{
  if (value < 1 || value > std::numeric_limits<int32_t>::max()) {
    throw std::invalid_argument("row counts, dimension and k must be positive 32-bit integers");
  }
}

size_t matrix_bytes(int64_t rows, int64_t dims)
{
  // Both extents have been checked. Their product times sizeof(float) fits size_t on x86-64.
  return static_cast<size_t>(rows) * static_cast<size_t>(dims) * sizeof(float);
}

struct Context {
  rmm::cuda_stream stream;
  raft::device_resources resources{stream};
  rmm::device_buffer probes;
  rmm::device_buffer row_distances;
  rmm::device_buffer row_ptrs, probe_norms, scores, selected_indices, selected_scores;
  int64_t nq, dims, k;
  unsigned int register_flags = cudaHostRegisterMapped;

  Context(float const* queries, int64_t nq, int64_t dims, int64_t k)
    : probes(matrix_bytes(nq, dims), stream),
      row_distances(nq * sizeof(float), stream), nq(nq), dims(dims), k(k)
  {
    int device, supports_read_only;
    check(cudaGetDevice(&device), "cudaGetDevice");
    check(cudaDeviceGetAttribute(&supports_read_only, cudaDevAttrHostRegisterReadOnlySupported,
                                 device), "cudaDeviceGetAttribute(host register read only)");
    if (supports_read_only) { register_flags |= cudaHostRegisterReadOnly; }
    check(cudaMemcpyAsync(probes.data(), queries, probes.size(), cudaMemcpyHostToDevice,
                          stream.value()), "copy probes");
    check(cudaStreamSynchronize(stream.value()), "synchronize probes");
  }
};

class HostTile {
 public:
  HostTile(void const* rows, size_t bytes, Context const& ctx)
    : host_(const_cast<void*>(rows)), stream_(ctx.stream.value())
  {
    check(cudaHostRegister(host_, bytes, ctx.register_flags), "cudaHostRegister corpus tile");
  }
  HostTile(HostTile const&) = delete;
  HostTile& operator=(HostTile const&) = delete;

  ~HostTile()
  {
    // Also guard exceptions from Sirius and partial result copies.
    if (host_) {
      cudaStreamSynchronize(stream_);
      cudaHostUnregister(host_);
    }
  }

  void const* device_data() const
  {
    void* mapped = nullptr;
    check(cudaHostGetDevicePointer(&mapped, host_, 0), "cudaHostGetDevicePointer corpus tile");
    return mapped;
  }

  void finish()
  {
    check(cudaStreamSynchronize(stream_), "synchronize corpus search and result copies");
    check(cudaHostUnregister(host_), "cudaHostUnregister corpus tile");
    host_ = nullptr;
  }

 private:
  std::unique_lock<std::mutex> lock_{registration_mutex};
  void* host_;
  cudaStream_t stream_;
};

struct PageRange {
  uintptr_t begin, end;
  unsigned char* device = nullptr;
  bool owned = false;
};

class MappedBatch {
 public:
  explicit MappedBatch(cudaStream_t stream) : stream_(stream) {}
  ~MappedBatch()
  {
    if (!finished_) {
      cudaStreamSynchronize(stream_);
      unregister_pages();
    }
  }

  void map(void const* const* rows, int64_t count, size_t bytes, unsigned flags)
  {
    const long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0) { throw std::runtime_error("cannot determine system page size"); }
    const uintptr_t page = static_cast<uintptr_t>(page_size);
    ranges_.reserve(count);
    for (int64_t i = 0; i < count; ++i) {
      const auto addr = reinterpret_cast<uintptr_t>(rows[i]);
      if (!addr || addr > UINTPTR_MAX - bytes - (page - 1)) {
        throw std::invalid_argument("invalid corpus row address");
      }
      ranges_.push_back({addr / page * page, (addr + bytes + page - 1) / page * page});
    }
    std::sort(ranges_.begin(), ranges_.end(), [](auto const& a, auto const& b) {
      return a.begin < b.begin;
    });
    size_t used = 0;
    for (auto const range : ranges_) {
      if (used && range.begin <= ranges_[used - 1].end) {
        ranges_[used - 1].end = std::max(ranges_[used - 1].end, range.end);
      } else {
        ranges_[used++] = range;
      }
    }
    ranges_.resize(used);
    for (auto& range : ranges_) {
      auto base = reinterpret_cast<void*>(range.begin);
      check(cudaHostRegister(base, range.end - range.begin, flags), "register native corpus pages");
      range.owned = true;
      void* device = nullptr;
      check(cudaHostGetDevicePointer(&device, base, 0), "map native corpus pages");
      range.device = static_cast<unsigned char*>(device);
    }
  }

  unsigned char const* device_row(void const* row) const
  {
    const auto addr = reinterpret_cast<uintptr_t>(row);
    auto range = std::lower_bound(ranges_.begin(), ranges_.end(), addr,
                                  [](auto const& r, uintptr_t p) { return r.end <= p; });
    return range->device + (addr - range->begin);
  }

  void finish()
  {
    check(cudaStreamSynchronize(stream_), "synchronize native corpus batch");
    check(unregister_pages(), "unregister native corpus pages");
    finished_ = true;
  }

 private:
  cudaError_t unregister_pages() noexcept
  {
    cudaError_t first_error = cudaSuccess;
    for (auto& range : ranges_) {
      if (range.owned) {
        auto status = cudaHostUnregister(reinterpret_cast<void*>(range.begin));
        if (status == cudaSuccess) { range.owned = false; }
        else if (first_error == cudaSuccess) { first_error = status; }
      }
    }
    return first_error;
  }

  std::unique_lock<std::mutex> lock_{registration_mutex};
  std::vector<PageRange> ranges_;
  cudaStream_t stream_;
  bool finished_ = false;
};
}  // namespace

extern "C" char const* sirius_host_error() noexcept { return last_error; }

extern "C" int sirius_host_create(float const* queries, int64_t nq, int64_t dims, int64_t k,
                                  void** context) noexcept
{
  return call([&] {
    if (!context) { throw std::invalid_argument("null context output"); }
    *context = nullptr;
    if (!queries) { throw std::invalid_argument("null queries"); }
    check_extent(nq);
    check_extent(dims);
    check_extent(k);
    *context = new Context(queries, nq, dims, k);
  });
}

// Outputs are row-major [nq, min(k, nrows)] tile-local indices and cosine distances.
extern "C" int sirius_host_search(void* context, float const* rows, int64_t nrows,
                                  int64_t* indices, float* distances) noexcept
{
  return call([&] {
    if (!context || !rows || !indices || !distances) {
      throw std::invalid_argument("null search input or output pointer");
    }
    if (reinterpret_cast<uintptr_t>(rows) % alignof(float) != 0) {
      throw std::invalid_argument("unaligned FP32 matrix; use the single-row byte API");
    }
    check_extent(nrows);
    auto& ctx        = *static_cast<Context*>(context);
    auto const k     = std::min(ctx.k, nrows);
    auto const count = ctx.nq * k;
    if (count > std::numeric_limits<cudf::size_type>::max()) {
      throw std::invalid_argument("tile result exceeds cuDF column size limit");
    }
    HostTile tile(rows, matrix_bytes(nrows, ctx.dims), ctx);
    auto const corpus = raft::make_device_matrix_view(
      static_cast<float const*>(tile.device_data()), nrows, ctx.dims);
    auto const probes = raft::make_device_matrix_view(
      static_cast<float const*>(ctx.probes.data()), ctx.nq, ctx.dims);
    auto result = sirius::vss::brute_force_knn(ctx.resources, corpus, probes, k,
                                               cuvs::distance::DistanceType::CosineExpanded);
    if (result.n_queries != ctx.nq || result.k != k) {
      throw std::runtime_error("Sirius returned unexpected output dimensions");
    }
    check(cudaMemcpyAsync(indices, result.neighbors->view().data<int64_t>(), count * sizeof(*indices),
                          cudaMemcpyDeviceToHost, ctx.stream.value()), "copy result indices");
    check(cudaMemcpyAsync(distances, result.distances->view().data<float>(), count * sizeof(*distances),
                          cudaMemcpyDeviceToHost, ctx.stream.value()), "copy result distances");
    tile.finish();
  });
}

extern "C" int sirius_host_search_row(void* context, void const* row,
                                      int64_t* indices, float* distances) noexcept
{
  if (reinterpret_cast<uintptr_t>(row) % alignof(float) == 0) {
    return sirius_host_search(context, static_cast<float const*>(row), 1, indices, distances);
  }
  return call([&] {
    if (!context || !indices || !distances) {
      throw std::invalid_argument("null search input or output pointer");
    }
    auto& ctx = *static_cast<Context*>(context);
    HostTile tile(row, matrix_bytes(1, ctx.dims), ctx);
    check(launch_unaligned_row_cosine(static_cast<unsigned char const*>(tile.device_data()),
                                      static_cast<float const*>(ctx.probes.data()), ctx.nq, ctx.dims,
                                      static_cast<float*>(ctx.row_distances.data()), ctx.stream.value()),
          "launch unaligned row cosine");
    check(cudaMemcpyAsync(distances, ctx.row_distances.data(), ctx.row_distances.size(),
                          cudaMemcpyDeviceToHost, ctx.stream.value()), "copy single-row distances");
    tile.finish();
    std::fill_n(indices, ctx.nq, int64_t{0});
  });
}

extern "C" void sirius_host_destroy(void* context) noexcept { delete static_cast<Context*>(context); }

extern "C" int sirius_host_search_rows(void* context, void const* const* rows, int64_t const* ids,
                                       int64_t nrows, int64_t* indices, float* distances) noexcept
{
  return call([&] {
    if (!context || !rows || !ids || !indices || !distances) {
      throw std::invalid_argument("null native batch input or output");
    }
    auto& ctx = *static_cast<Context*>(context);
    if (nrows < 1 || nrows > 4096 || ctx.nq > 128 || ctx.dims > 16384 || ctx.k > 64) {
      throw std::invalid_argument("native batch exceeds supported shape");
    }
    auto const k = std::min(ctx.k, nrows);
    const size_t count = static_cast<size_t>(ctx.nq * k);
    std::vector<int> order(nrows);
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(), [&](int i, int j) { return ids[i] < ids[j]; });
    std::vector<unsigned char const*> mapped(nrows);
    MappedBatch batch(ctx.stream.value());
    batch.map(rows, nrows, matrix_bytes(1, ctx.dims), ctx.register_flags);
    for (int i = 0; i < nrows; ++i) { mapped[i] = batch.device_row(rows[order[i]]); }

    auto probes = static_cast<float const*>(ctx.probes.data());
    if (ctx.probe_norms.size() == 0) {
      rmm::device_buffer norms(ctx.nq * sizeof(double), ctx.stream);
      check(launch_probe_norms(probes, ctx.nq, ctx.dims, static_cast<double*>(norms.data()),
                               ctx.stream.value()), "compute probe norms");
      ctx.probe_norms = std::move(norms);
    }
    ctx.row_ptrs.resize(nrows * sizeof(mapped[0]), ctx.stream);
    ctx.scores.resize(matrix_bytes(ctx.nq, nrows), ctx.stream);
    ctx.selected_scores.resize(count * sizeof(float), ctx.stream);
    ctx.selected_indices.resize(count * sizeof(int64_t), ctx.stream);
    check(cudaMemcpyAsync(ctx.row_ptrs.data(), mapped.data(), ctx.row_ptrs.size(),
                          cudaMemcpyHostToDevice, ctx.stream.value()), "copy row pointer directory");
    check(launch_scatter_cosine(static_cast<unsigned char const* const*>(ctx.row_ptrs.data()), nrows,
                                probes, static_cast<double const*>(ctx.probe_norms.data()),
                                ctx.nq, ctx.dims, static_cast<float*>(ctx.scores.data()),
                                ctx.stream.value()), "compute mapped batch cosine distances");
    // This is the cuVS selector used by Sirius gemm_topk. Stable selection
    // resolves equal FP32 distances by the index in our ID-ordered directory.
    cuvs::selection::select_k(ctx.resources,
      raft::make_device_matrix_view(static_cast<float const*>(ctx.scores.data()), ctx.nq, nrows),
      std::nullopt,
      raft::make_device_matrix_view(static_cast<float*>(ctx.selected_scores.data()), ctx.nq, k),
      raft::make_device_matrix_view(static_cast<int64_t*>(ctx.selected_indices.data()), ctx.nq, k),
      true, true, cuvs::selection::SelectAlgo::kWarpDistributedShmStable);
    check(cudaMemcpyAsync(indices, ctx.selected_indices.data(), count * sizeof(*indices),
                          cudaMemcpyDeviceToHost, ctx.stream.value()), "copy native top-k indices");
    check(cudaMemcpyAsync(distances, ctx.selected_scores.data(), count * sizeof(*distances),
                          cudaMemcpyDeviceToHost, ctx.stream.value()), "copy native top-k scores");
    batch.finish();
    for (size_t i = 0; i < count; ++i) {
      if (distances[i] < 0) { throw InvalidVector(); }
      if (indices[i] < 0 || indices[i] >= nrows) { throw std::runtime_error("invalid cuVS index"); }
      indices[i] = order[indices[i]];
    }
  });
}
