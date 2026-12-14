// Copyright (c) 2026 OceanBase
// SPDX-License-Identifier: Apache-2.0
// Independent, exhaustive FP64 cosine Top-K for the scaled upstream fixture.
// Streams one document tile at a time, retaining the K winners per query.
#include "upstream_scale_dimensions.h"

#include <cublas_v2.h>
#include <cuda_runtime.h>
#include <math_constants.h>

#include <algorithm>
#include <climits>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
constexpr int dims = scale_dimensions;
constexpr int query_count = 1000;
constexpr int result_count = query_count * scale_k;
constexpr int tile_size = 32768;
constexpr int threads = 256;
static_assert(scale_k <= threads);

void check(cudaError_t status) {
  if (status != cudaSuccess) throw std::runtime_error(cudaGetErrorString(status));
}

void check(cublasStatus_t status) {
  if (status != CUBLAS_STATUS_SUCCESS)
    throw std::runtime_error("cuBLAS error " + std::to_string(static_cast<int>(status)));
}

template <typename T>
struct DeviceBuffer {
  T* ptr = nullptr;
  explicit DeviceBuffer(size_t elements) { check(cudaMalloc(&ptr, elements * sizeof(T))); }
  ~DeviceBuffer() { cudaFree(ptr); }
  DeviceBuffer(const DeviceBuffer&) = delete;
  DeviceBuffer& operator=(const DeviceBuffer&) = delete;
};

struct Blas {
  cublasHandle_t handle;
  Blas() { check(cublasCreate(&handle)); }
  ~Blas() { cublasDestroy(handle); }
};

__global__ void normalize(const float* input, int rows, double* output) {
  int row = blockIdx.x * blockDim.x + threadIdx.x;
  if (row >= rows) return;
  const int first = row * dims;
  double norm2 = 0.;
  for (int d = 0; d < dims; ++d) {
    double x = input[first + d];
    norm2 += x * x;
  }
  const double inv = 1. / sqrt(norm2);
  for (int d = 0; d < dims; ++d) output[first + d] = input[first + d] * inv;
}

__device__ bool wins(double score, int id, double best, int best_id) {
  return score > best || (score == best && id < best_id);
}

__global__ void collect_winners(const double* scores, int rows, int score_rows, int previous_rows,
                                double* best_scores, int* best_ids) {
  __shared__ double values[threads];
  __shared__ int indices[threads];
  const int tid = threadIdx.x;
  const int q = blockIdx.x;
  const double* column = scores + static_cast<int64_t>(q) * score_rows;
  const int first = q * scale_k;
  // Each thread keeps its own sorted list. Distribute the previous tile's
  // survivors across threads so they compete exactly once in this reduction.
  double local_scores[scale_k];
  int local_ids[scale_k];
  #pragma unroll
  for (int rank = 0; rank < scale_k; ++rank) {
    local_scores[rank] = -CUDART_INF;
    local_ids[rank] = INT_MAX;
  }
  if (previous_rows > 0 && tid < scale_k) {
    local_scores[0] = best_scores[first + tid];
    local_ids[0] = best_ids[first + tid];
  }
  for (int i = tid; i < rows; i += blockDim.x) {
    double score = column[i];
    int id = previous_rows + i + 1;
    if (!wins(score, id, local_scores[scale_k - 1], local_ids[scale_k - 1])) continue;
    #pragma unroll
    for (int rank = 0; rank < scale_k; ++rank) {
      if (wins(score, id, local_scores[rank], local_ids[rank])) {
        const double displaced_score = local_scores[rank];
        const int displaced_id = local_ids[rank];
        local_scores[rank] = score;
        local_ids[rank] = id;
        score = displaced_score;
        id = displaced_id;
      }
    }
  }

  // Merge the sorted lists by reducing their heads and removing only the
  // emitted document. Application IDs are unique across the entire prefix.
  for (int rank = 0; rank < scale_k; ++rank) {
    values[tid] = local_scores[0];
    indices[tid] = local_ids[0];
    __syncthreads();
    for (int step = blockDim.x / 2; step > 0; step /= 2) {
      if (tid < step && wins(values[tid + step], indices[tid + step], values[tid], indices[tid])) {
        values[tid] = values[tid + step];
        indices[tid] = indices[tid + step];
      }
      __syncthreads();
    }
    if (tid == 0) {
      best_scores[first + rank] = values[0];
      best_ids[first + rank] = indices[0];
    }
    if (rank + 1 == scale_k) break;
    if (local_ids[0] == indices[0]) {
      #pragma unroll
      for (int j = 1; j < scale_k; ++j) {
        local_scores[j - 1] = local_scores[j];
        local_ids[j - 1] = local_ids[j];
      }
      local_scores[scale_k - 1] = -CUDART_INF;
      local_ids[scale_k - 1] = INT_MAX;
    }
    __syncthreads();
  }
}

void read_vectors(std::istream& source, std::vector<float>& data, int rows) {
  if (!source.read(reinterpret_cast<char*>(data.data()), sizeof(float) * dims * rows))
    throw std::runtime_error("truncated FP32 matrix");
}

int run(int argc, char** argv) {
  if (argc < 5) throw std::invalid_argument("usage: oracle DOCS.f32|- QUERIES.f32 OUTPUT_DIR ROWS [ROWS ...]");
  std::vector<int64_t> checkpoints;
  for (int i = 4; i < argc; ++i) {
    const int64_t rows = std::stoll(argv[i]);
    if (rows < scale_k || rows > INT_MAX) throw std::invalid_argument("corpus size must be in [K, INT_MAX]");
    checkpoints.push_back(rows);
  }
  std::sort(checkpoints.begin(), checkpoints.end());
  checkpoints.erase(std::unique(checkpoints.begin(), checkpoints.end()), checkpoints.end());
  const bool from_stdin = std::string(argv[1]) == "-";
  if ((!from_stdin && std::filesystem::file_size(argv[1]) < static_cast<uint64_t>(checkpoints.back()) * dims * sizeof(float))
      || std::filesystem::file_size(argv[2]) != query_count * dims * sizeof(float))
    throw std::invalid_argument("input shape does not match fixture");
  const std::filesystem::path out_dir(argv[3]);
  std::ifstream source, queries(argv[2], std::ios::binary);
  if (!from_stdin) source.open(argv[1], std::ios::binary);
  std::istream& docs = from_stdin ? std::cin : static_cast<std::istream&>(source);
  std::vector<float> host(tile_size * dims);
  DeviceBuffer<float> input(tile_size * dims);
  DeviceBuffer<double> x(tile_size * dims), q(query_count * dims), scores(size_t(tile_size) * query_count);
  DeviceBuffer<double> best_scores(result_count);
  DeviceBuffer<int> best_ids(result_count);
  Blas blas;
  read_vectors(queries, host, query_count);
  check(cudaMemcpy(input.ptr, host.data(), sizeof(float) * dims * query_count, cudaMemcpyHostToDevice));
  normalize<<<(query_count + threads - 1) / threads, threads>>>(input.ptr, query_count, q.ptr);
  check(cudaGetLastError());
  const double alpha = 1., beta = 0.;
  int64_t offset = 0;
  for (int64_t target : checkpoints) {
    while (offset < target) {
      const int rows = static_cast<int>(std::min<int64_t>(tile_size, target - offset));
      read_vectors(docs, host, rows);
      check(cudaMemcpy(input.ptr, host.data(), sizeof(float) * dims * rows, cudaMemcpyHostToDevice));
      normalize<<<(rows + threads - 1) / threads, threads>>>(input.ptr, rows, x.ptr);
      check(cudaGetLastError());
      // Different GEMM shapes can round even identical documents differently.
      // Keep Top-K tails on the same GEMM kernel and ignore padded rows during selection.
      const int score_rows = scale_k == 1 ? rows : tile_size;
      if (rows < score_rows) {
        check(cudaMemset(x.ptr + rows * dims, 0, sizeof(double) * dims * (score_rows - rows)));
      }
      check(cublasDgemm(blas.handle, CUBLAS_OP_T, CUBLAS_OP_N, score_rows, query_count, dims,
                        &alpha, x.ptr, dims, q.ptr, dims, &beta, scores.ptr, score_rows));
      collect_winners<<<query_count, threads>>>(scores.ptr, rows, score_rows, offset,
                                                best_scores.ptr, best_ids.ptr);
      check(cudaGetLastError());
      offset += rows;
    }
    std::vector<double> vals(result_count);
    std::vector<int> ids(result_count);
    check(cudaMemcpy(vals.data(), best_scores.ptr, result_count * sizeof(double), cudaMemcpyDeviceToHost));
    check(cudaMemcpy(ids.data(), best_ids.ptr, result_count * sizeof(int), cudaMemcpyDeviceToHost));
    std::ofstream output(out_dir / ("oracle-" + std::to_string(target) + ".tsv"));
    output.exceptions(std::ios::badbit | std::ios::failbit);
    output << "query_id\tdocument_id\tcosine_distance\n" << std::setprecision(17);
    for (int i = 0; i < result_count; ++i) {
      if (!std::isfinite(vals[i]) || ids[i] < 1 || ids[i] > target)
        throw std::runtime_error("invalid oracle winner");
      output << i / scale_k << '\t' << ids[i] << '\t' << std::clamp(1. - vals[i], 0., 2.) << '\n';
    }
    std::cout << "Verified FP64 oracle through " << target << " documents" << std::endl;
  }
  return 0;
}
}  // namespace

int main(int argc, char** argv) {
  try { return run(argc, argv); }
  catch (const std::exception& e) { std::cerr << e.what() << '\n'; return 1; }
}
