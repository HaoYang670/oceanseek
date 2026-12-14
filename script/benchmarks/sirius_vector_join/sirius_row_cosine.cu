#include "sirius_row_cosine.h"
#include <cuda_runtime.h>

namespace {
constexpr int threads_per_block = 128;
constexpr int lanes_per_probe = 32;

// Each warp checks one row in its final device allocation. Reducing unsigned
// magnitude bits makes every NaN and infinity larger than every finite value.
__global__ void prepare_cosine_rows(float* vectors, int64_t rows, int dims, int* invalid)
{
  const int64_t row_id = (int64_t{blockIdx.x} * blockDim.x + threadIdx.x) / warpSize;
  if (row_id >= rows) { return; }
  float* row = vectors + row_id * dims;
  const int lane = threadIdx.x % warpSize;
  unsigned magnitude = 0;
  for (int d = lane; d < dims; d += warpSize) {
    magnitude = max(magnitude, __float_as_uint(row[d]) & 0x7fffffffu);
  }
  for (int offset = warpSize / 2; offset > 0; offset /= 2) {
    magnitude = max(magnitude, __shfl_xor_sync(0xffffffffu, magnitude, offset));
  }
  if (magnitude == 0 || magnitude >= 0x7f800000u) {
    if (lane == 0) { atomicExch(invalid, 1); }
    return;
  }

  // cuVS computes cosine norms in FP32. A power-of-two scale preserves
  // direction and keeps the squared norms in range even for extreme rows.
  const float maximum = __uint_as_float(magnitude);
  if (maximum < 0x1p-20f || maximum > 0x1p20f) {
    const int exponent = ilogbf(maximum);
    for (int d = lane; d < dims; d += warpSize) {
      row[d] = scalbnf(row[d], -exponent);
    }
  }
}

// A native LOB's payload can begin between naturally aligned float addresses.
// Decode its little-endian IEEE-754 bytes in registers; the input stays mapped.
__device__ float read_coordinate(unsigned char const* p)
{
  uint32_t bits = uint32_t{p[0]} | (uint32_t{p[1]} << 8) |
                  (uint32_t{p[2]} << 16) | (uint32_t{p[3]} << 24);
  return __uint_as_float(bits);
}

__global__ void unaligned_row_cosine(unsigned char const* row, float const* probes,
                                     int64_t nq, int64_t dims, float* distances)
{
  int64_t q = (int64_t{blockIdx.x} * blockDim.x + threadIdx.x) / lanes_per_probe;
  if (q >= nq) { return; }
  int lane = threadIdx.x % lanes_per_probe;
  double dot = 0, row_sq = 0, probe_sq = 0;
  for (int64_t d = lane; d < dims; d += lanes_per_probe) {
    double x = read_coordinate(row + d * sizeof(float));
    double y = probes[q * dims + d];
    dot += x * y;
    row_sq += x * x;
    probe_sq += y * y;
  }
  for (int offset = lanes_per_probe / 2; offset != 0; offset /= 2) {
    dot += __shfl_down_sync(0xffffffffu, dot, offset);
    row_sq += __shfl_down_sync(0xffffffffu, row_sq, offset);
    probe_sq += __shfl_down_sync(0xffffffffu, probe_sq, offset);
  }
  if (lane == 0) {
    distances[q] = static_cast<float>(1.0 - dot / (sqrt(row_sq) * sqrt(probe_sq)));
  }
}
}  // namespace

cudaError_t launch_prepare_cosine_rows(float* vectors, int64_t rows, int dims, int* invalid,
                                       cudaStream_t stream)
{
  constexpr int rows_per_block = threads_per_block / 32;
  const int blocks = static_cast<int>((rows + rows_per_block - 1) / rows_per_block);
  prepare_cosine_rows<<<blocks, threads_per_block, 0, stream>>>(vectors, rows, dims, invalid);
  return cudaGetLastError();
}

cudaError_t launch_unaligned_row_cosine(unsigned char const* row, float const* probes,
                                        int64_t nq, int64_t dims, float* distances,
                                        cudaStream_t stream)
{
  constexpr int probes_per_block = threads_per_block / lanes_per_probe;
  int blocks = static_cast<int>((nq + probes_per_block - 1) / probes_per_block);
  unaligned_row_cosine<<<blocks, threads_per_block, 0, stream>>>(row, probes, nq, dims, distances);
  return cudaGetLastError();
}

namespace {
constexpr int threads = 256;
constexpr int warps = threads / 32;
constexpr int chunk_dims = 1024;

__device__ double warp_sum(double x)
{
  for (int delta = 16; delta; delta /= 2) {
    x += __shfl_down_sync(0xffffffffu, x, delta);
  }
  return x;
}

__global__ void probe_norms(float const* probes, int dims, double* norms)
{
  int q = blockIdx.x;
  double sq = 0;
  for (int d = threadIdx.x; d < dims; d += 32) {
    double x = probes[q * dims + d];
    sq += x * x;
  }
  sq = warp_sum(sq);
  if (threadIdx.x == 0) { norms[q] = sqrt(sq); }
}

// One block owns one source row. Stage a chunk in shared memory once for all
// probes. No row survives the block, and no full device corpus tile is built.
template <int groups>
__global__ void scatter_cosine(unsigned char const* const* rows, int nrows, float const* probes,
                               double const* norms, int nq, int dims, float* distances)
{
  int row = blockIdx.x;
  auto src = rows[row];
  int tid = threadIdx.x, lane = tid % 32, warp = tid / 32;
  __shared__ float coordinates[chunk_dims];
  __shared__ double partial_norms[warps];
  double dot[groups] = {};
  double sq = 0;
  for (int first = 0; first < dims; first += chunk_dims) {
    int width = min(chunk_dims, dims - first);
    for (int d = tid; d < width; d += threads) {
      const float x = reinterpret_cast<uintptr_t>(src) % alignof(float) == 0
                        ? reinterpret_cast<float const*>(src)[first + d]
                        : read_coordinate(src + (first + d) * sizeof(float));
      coordinates[d] = x;
      sq += double{x} * x;
    }
    __syncthreads();
    #pragma unroll
    for (int g = 0; g < groups; ++g) {
      int q = warp + g * warps;
      if (q < nq) {
        for (int d = lane; d < width; d += 32) {
          dot[g] += double{coordinates[d]} * probes[q * dims + first + d];
        }
      }
    }
    __syncthreads();
  }
  sq = warp_sum(sq);
  if (lane == 0) { partial_norms[warp] = sq; }
  __syncthreads();
  if (warp == 0) {
    sq = warp_sum(lane < warps ? partial_norms[lane] : 0.0);
    if (lane == 0) { partial_norms[0] = sqrt(sq); }
  }
  __syncthreads();
  #pragma unroll
  for (int g = 0; g < groups; ++g) {
    int q = warp + g * warps;
    if (q < nq) {
      double dp = warp_sum(dot[g]);
      if (lane == 0) {
        double similarity = dp / (partial_norms[0] * norms[q]);
        // Invalid input must survive top-k even when the offending row would be a loser.
        distances[q * nrows + row] = isfinite(similarity)
          ? static_cast<float>(1.0 - fmax(-1.0, fmin(1.0, similarity))) : -1.0f;
      }
    }
  }
}
} // namespace

cudaError_t launch_probe_norms(float const* probes, int nq, int dims, double* norms,
                               cudaStream_t stream)
{
  probe_norms<<<nq, 32, 0, stream>>>(probes, dims, norms);
  return cudaGetLastError();
}

cudaError_t launch_scatter_cosine(unsigned char const* const* rows, int nrows, float const* probes,
                                  double const* norms, int nq, int dims, float* distances,
                                  cudaStream_t stream)
{
  if (nq <= 64) {
    scatter_cosine<8><<<nrows, threads, 0, stream>>>(rows, nrows, probes, norms, nq, dims, distances);
  } else {
    scatter_cosine<16><<<nrows, threads, 0, stream>>>(rows, nrows, probes, norms, nq, dims, distances);
  }
  return cudaGetLastError();
}
