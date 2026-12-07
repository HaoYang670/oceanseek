#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <cuda_runtime_api.h>
#include <cuvs/neighbors/brute_force.h>
#include <filesystem>
#include <fstream>
#include <numeric>
#include <omp.h>
#include <random>
#include <stdexcept>
#include <string_view>
#include <utility>
#include <vector>

// Fortran BLAS: contiguous row-major [n, d] vectors are column-major [d, n].
extern "C" void sgemm_(const char *, const char *, const int *, const int *,
                       const int *, const float *, const float *, const int *,
                       const float *, const int *, const float *, float *,
                       const int *);

extern "C" int openblas_get_num_threads();
extern "C" char *openblas_get_config();

void check_cuda(cudaError_t rc) {
  if (rc != cudaSuccess)
    throw std::runtime_error(cudaGetErrorString(rc));
}
void check_cuvs(cuvsError_t rc) {
  if (rc != CUVS_SUCCESS)
    throw std::runtime_error(cuvsGetLastErrorText());
}
template <class F> double timed(F &&body) {
  auto start = std::chrono::steady_clock::now();
  body();
  return std::chrono::duration<double, std::milli>(
             std::chrono::steady_clock::now() - start)
      .count();
}
template <class F> double median(F &&body) {
  body();
  std::array<double, 7> samples;
  for (auto &sample : samples)
    sample = timed(body);
  std::sort(samples.begin(), samples.end());
  return samples[samples.size() / 2];
}
struct DeviceMatrix {
  std::array<int64_t, 2> shape;
  DLManagedTensor tensor{};
  DeviceMatrix(int rows, int cols, DLDataType dtype) : shape{rows, cols} {
    auto &t = tensor.dl_tensor;
    t.dtype = dtype;
    t.device = {kDLCUDA, 0};
    t.ndim = 2;
    t.shape = shape.data();
    check_cuda(cudaMalloc(&t.data, size_t(rows) * cols * dtype.bits / 8));
  }
  DeviceMatrix(const DeviceMatrix &) = delete;
  ~DeviceMatrix() { cudaFree(tensor.dl_tensor.data); }
  void *data() const { return tensor.dl_tensor.data; }
};

// Write native-endian FP32 rows for sirius_sql.py; export requires no CUDA device.
void write_fixture(const std::filesystem::path &dir,
                   const std::vector<float> &corpus,
                   const std::vector<float> &probes) {
  if (!std::filesystem::create_directory(dir))
    throw std::runtime_error("fixture directory already exists");
  auto write = [&](const char *name, const std::vector<float> &rows) {
    std::ofstream out;
    out.exceptions(std::ios::badbit | std::ios::failbit);
    out.open(dir / name, std::ios::binary);
    out.write(reinterpret_cast<const char *>(rows.data()),
              static_cast<std::streamsize>(rows.size() * sizeof(float)));
    out.close();
  };
  try {
    write("corpus.bin", corpus);
    write("queries.bin", probes);
  } catch (...) {
    std::error_code ignored;
    std::filesystem::remove(dir / "corpus.bin", ignored);
    std::filesystem::remove(dir / "queries.bin", ignored);
    std::filesystem::remove(dir, ignored);
    throw;
  }
}

int main(int argc, char **argv) {
  bool export_only = argc == 3 && std::string_view(argv[1]) == "--write-fixture";
  if (argc != 1 && !export_only) {
    std::fprintf(stderr, "usage: %s [--write-fixture NEW_DIRECTORY]\n", argv[0]);
    return 2;
  }
  constexpr int n = 32768, d = 768, k = 10, max_q = 256;
  std::mt19937 rng(42);
  std::normal_distribution<float> normal;
  auto generate = [&](int rows) {
    std::vector<float> matrix(size_t(rows) * d);
    for (int i = 0; i < rows; ++i) {
      float *row = matrix.data() + size_t(i) * d;
      for (int j = 0; j < d; ++j)
        row[j] = normal(rng);
      float norm = std::sqrt(std::inner_product(row, row + d, row, 0.0));
      for (int j = 0; j < d; ++j)
        row[j] /= norm;
    }
    return matrix;
  };
  auto base = generate(n), query = generate(max_q);
  if (export_only) {
    try {
      write_fixture(argv[2], base, query);
    } catch (const std::exception &error) {
      std::fprintf(stderr, "fixture export failed: %s\n", error.what());
      return 1;
    }
    return 0;
  }
  std::printf("%s, BLAS threads=%d, OpenMP threads=%d\n", openblas_get_config(),
              openblas_get_num_threads(), omp_get_max_threads());
  cuvsResources_t res{};
  check_cuvs(cuvsResourcesCreate(&res));
  DeviceMatrix dataset(n, d, {kDLFloat, 32, 1});
  auto copy_dataset = [&] {
    check_cuda(cudaMemcpy(dataset.data(), base.data(),
                          base.size() * sizeof(float), cudaMemcpyHostToDevice));
    check_cuda(cudaDeviceSynchronize());
  };
  const double upload_ms = median(copy_dataset);
  cuvsBruteForceIndex_t idx{};
  auto build = [&] {
    check_cuvs(cuvsBruteForceIndexCreate(&idx));
    check_cuvs(
        cuvsBruteForceBuild(res, &dataset.tensor, CosineExpanded, 0, idx));
    check_cuvs(cuvsStreamSync(res));
  };
  auto destroy = [&] {
    check_cuvs(cuvsBruteForceIndexDestroy(idx));
    check_cuvs(cuvsStreamSync(res));
  };
  const double build_ms = median([&] {
    build();
    destroy();
  });
  build();
  std::printf("rows=%d dim=%d k=%d upload_ms=%.3f build_destroy_ms=%.3f\n", n,
              d, k, upload_ms, build_ms);
  std::puts(
      "batch cpu_ms gpu_resident_call_ms id_set_overlap max_distance_error");
  for (int b : {1, 8, 64, 256}) {
    std::vector<float> scores(size_t(n) * b);
    using Match = std::pair<float, int>;
    std::vector<std::array<Match, k>> nearest(b);
    auto cpu = [&] {
      const float one = 1, zero = 0;
      sgemm_("T", "N", &n, &b, &d, &one, base.data(), &d, query.data(), &d,
             &zero, scores.data(), &n);
#pragma omp parallel for schedule(static) if (b >= 8)
      for (int i = 0; i < b; ++i) {
        auto &best = nearest[i];
        const float *row = scores.data() + size_t(i) * n;
        for (int j = 0; j < k; ++j)
          best[j] = {-row[j], j};
        std::make_heap(best.begin(), best.end());
        for (int j = k; j < n; ++j) {
          if (-row[j] < best.front().first) {
            std::pop_heap(best.begin(), best.end());
            best.back() = {-row[j], j};
            std::push_heap(best.begin(), best.end());
          }
        }
        std::sort_heap(best.begin(), best.end());
      }
    };
    double cpu_ms = median(cpu);
    DeviceMatrix queries(b, d, {kDLFloat, 32, 1}), ids(b, k, {kDLInt, 64, 1}),
        distances(b, k, {kDLFloat, 32, 1});
    std::vector<int64_t> found(b * k);
    std::vector<float> distance(b * k);
    auto search = [&](DeviceMatrix &probe, DeviceMatrix &neighbors,
                      DeviceMatrix &distances, int query_offset, int count) {
      const float *start = query.data() + size_t(query_offset) * d;
      check_cuda(cudaMemcpy(probe.data(), start,
                            size_t(count) * d * sizeof(float),
                            cudaMemcpyHostToDevice));
      check_cuvs(cuvsBruteForceSearch(res, idx, &probe.tensor,
                                      &neighbors.tensor, &distances.tensor,
                                      {0, NO_FILTER}));
      check_cuvs(cuvsStreamSync(res));
      check_cuda(cudaMemcpy(found.data() + query_offset * k, neighbors.data(),
                            size_t(count) * k * sizeof(int64_t),
                            cudaMemcpyDeviceToHost));
      check_cuda(cudaMemcpy(distance.data() + query_offset * k,
                            distances.data(), size_t(count) * k * sizeof(float),
                            cudaMemcpyDeviceToHost));
    };
    auto validate = [&] {
      double max_error = 0;
      for (int i = 0; i < b; ++i) {
        std::array<int64_t, k> returned{}, expected{};
        for (int j = 0; j < k; ++j) {
          int64_t id = found[i * k + j];
          if (id < 0 || id >= n)
            throw std::runtime_error("invalid retrieved id");
          double reference = 1.0 - scores[size_t(i) * n + id];
          max_error =
              std::max(max_error, std::abs(distance[i * k + j] - reference));
          if (!std::isfinite(distance[i * k + j]))
            throw std::runtime_error("nonfinite distance");
          returned[j] = id;
          expected[j] = nearest[i][j].second;
        }
        std::sort(returned.begin(), returned.end());
        std::sort(expected.begin(), expected.end());
        if (returned != expected)
          throw std::runtime_error("top-k ID set differs from CPU reference");
      }
      if (max_error > 1e-4)
        throw std::runtime_error("distance differs from CPU reference");
      return max_error;
    };
    double gpu_ms = median([&] { search(queries, ids, distances, 0, b); });
    std::printf("%5d %8.3f %8.3f %d/%d %.2g\n", b, cpu_ms, gpu_ms, b * k, b * k,
                validate());
    if (b == 64) {
      DeviceMatrix q1(1, d, {kDLFloat, 32, 1}), id1(1, k, {kDLInt, 64, 1}),
          dist1(1, k, {kDLFloat, 32, 1});
      double scalar_ms = median([&] {
        for (int i = 0; i < b; ++i)
          search(q1, id1, dist1, i, 1);
      });
      std::printf("same_64_scalar_ms=%.3f batch_ms=%.3f ratio=%.2f "
                  "scalar_max_distance_error=%.2g\n",
                  scalar_ms, gpu_ms, scalar_ms / gpu_ms, validate());
    }
  }
  destroy();
  check_cuvs(cuvsResourcesDestroy(res));
}
