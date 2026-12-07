// C ABI for the native scan benchmark. Each call borrows one contiguous FP32
// corpus tile. Callers serialize access to a context on its current CUDA device.
#include "cuda/vss/brute_force_search.hpp"

#include <rmm/cuda_stream.hpp>
#include <rmm/device_buffer.hpp>

#include <cuda_runtime_api.h>

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <limits>
#include <stdexcept>
#include <string>

namespace {
thread_local char last_error[1024];

void check(cudaError_t status, char const* operation)
{
  if (status != cudaSuccess) {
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
  int64_t nq, dims, k;
  unsigned int register_flags = cudaHostRegisterMapped;

  Context(float const* queries, int64_t nq, int64_t dims, int64_t k)
    : probes(matrix_bytes(nq, dims), stream), nq(nq), dims(dims), k(k)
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
  HostTile(float const* rows, size_t bytes, Context const& ctx)
    : host_(const_cast<float*>(rows)), stream_(ctx.stream.value())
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

  float const* device_data() const
  {
    void* mapped = nullptr;
    check(cudaHostGetDevicePointer(&mapped, host_, 0), "cudaHostGetDevicePointer corpus tile");
    return static_cast<float const*>(mapped);
  }

  void finish()
  {
    check(cudaStreamSynchronize(stream_), "synchronize corpus search and result copies");
    check(cudaHostUnregister(host_), "cudaHostUnregister corpus tile");
    host_ = nullptr;
  }

 private:
  void* host_;
  cudaStream_t stream_;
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
    check_extent(nrows);
    auto& ctx        = *static_cast<Context*>(context);
    auto const k     = std::min(ctx.k, nrows);
    auto const count = ctx.nq * k;
    if (count > std::numeric_limits<cudf::size_type>::max()) {
      throw std::invalid_argument("tile result exceeds cuDF column size limit");
    }
    HostTile tile(rows, matrix_bytes(nrows, ctx.dims), ctx);
    auto const corpus = raft::make_device_matrix_view(tile.device_data(), nrows, ctx.dims);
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

extern "C" void sirius_host_destroy(void* context) noexcept { delete static_cast<Context*>(context); }
