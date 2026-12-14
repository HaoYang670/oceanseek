// Copyright (c) 2026 OceanBase
// SPDX-License-Identifier: Apache-2.0
// Independent, exhaustive FP64 cosine Top-1 for the scaled upstream fixture.
// Streams the corpus once. Only one document tile and its scores reside on the GPU.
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
constexpr int tile_size = 32768;
constexpr int threads = 256;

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

__global__ void collect_winners(const double* scores, int rows, int64_t previous_rows,
                                double* best_scores, int64_t* best_ids) {
  __shared__ double values[threads];
  __shared__ int indices[threads];
  const int tid = threadIdx.x;
  const int q = blockIdx.x;
  const double* column = scores + static_cast<int64_t>(q) * rows;
  double winner = -CUDART_INF;
  int winner_index = INT_MAX;
  for (int i = tid; i < rows; i += blockDim.x) {
    if (wins(column[i], i, winner, winner_index)) {
      winner = column[i];
      winner_index = i;
    }
  }
  values[tid] = winner;
  indices[tid] = winner_index;
  __syncthreads();
  for (int step = blockDim.x / 2; step > 0; step /= 2) {
    if (tid < step && wins(values[tid + step], indices[tid + step], values[tid], indices[tid])) {
      values[tid] = values[tid + step];
      indices[tid] = indices[tid + step];
    }
    __syncthreads();
  }
  if (tid == 0 && (previous_rows == 0 || values[0] > best_scores[q])) {
    best_scores[q] = values[0];
    best_ids[q] = previous_rows + indices[0] + 1;  // Upstream application IDs start at one.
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
    if (rows <= 0 || rows > INT_MAX) throw std::invalid_argument("invalid corpus size");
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
  DeviceBuffer<double> best_scores(query_count);
  DeviceBuffer<int64_t> best_ids(query_count);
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
      check(cublasDgemm(blas.handle, CUBLAS_OP_T, CUBLAS_OP_N, rows, query_count, dims,
                        &alpha, x.ptr, dims, q.ptr, dims, &beta, scores.ptr, rows));
      collect_winners<<<query_count, threads>>>(scores.ptr, rows, offset, best_scores.ptr, best_ids.ptr);
      check(cudaGetLastError());
      offset += rows;
    }
    std::vector<double> vals(query_count);
    std::vector<int64_t> ids(query_count);
    check(cudaMemcpy(vals.data(), best_scores.ptr, query_count * sizeof(double), cudaMemcpyDeviceToHost));
    check(cudaMemcpy(ids.data(), best_ids.ptr, query_count * sizeof(int64_t), cudaMemcpyDeviceToHost));
    std::ofstream output(out_dir / ("oracle-" + std::to_string(target) + ".tsv"));
    output.exceptions(std::ios::badbit | std::ios::failbit);
    output << "query_id\tdocument_id\tcosine_distance\n" << std::setprecision(17);
    for (int i = 0; i < query_count; ++i) {
      if (!std::isfinite(vals[i]) || ids[i] < 1 || ids[i] > target)
        throw std::runtime_error("invalid oracle winner");
      output << i << '\t' << ids[i] << '\t' << std::clamp(1. - vals[i], 0., 2.) << '\n';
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
