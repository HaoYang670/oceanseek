#include "sirius_unaligned_row.h"
#include <cuda_runtime.h>

namespace {
constexpr int threads_per_block = 128;
constexpr int lanes_per_probe = 32;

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

cudaError_t launch_unaligned_row_cosine(unsigned char const* row, float const* probes,
                                        int64_t nq, int64_t dims, float* distances,
                                        cudaStream_t stream)
{
  constexpr int probes_per_block = threads_per_block / lanes_per_probe;
  int blocks = static_cast<int>((nq + probes_per_block - 1) / probes_per_block);
  unaligned_row_cosine<<<blocks, threads_per_block, 0, stream>>>(row, probes, nq, dims, distances);
  return cudaGetLastError();
}
