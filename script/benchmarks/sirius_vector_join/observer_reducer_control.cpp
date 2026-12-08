// GPU bridge and native merge only. The two files are the existing cuvs_batch fixture.
#include "pl/sys_package/ob_sirius_topk_merge.h"
#include "share/vector_type/ob_sirius_host_batch.h"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <memory>
#include <numeric>
#include <random>
#include <stdexcept>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#include <vector>

namespace {
constexpr int64_t corpus_rows = 32768, probes = 64, dims = 768, k = 10;

class MappedFile {
 public:
  MappedFile(const char *path, size_t bytes) : bytes_(bytes) {
    int fd = open(path, O_RDONLY);
    if (fd < 0) throw std::runtime_error("Cannot open fixture");
    struct stat status;
    if (fstat(fd, &status) || status.st_size < static_cast<off_t>(bytes)) {
      close(fd);
      throw std::runtime_error("Fixture is too short");
    }
    // SM75 registration requires writable-backed pages. MAP_PRIVATE leaves the file intact.
    address_ = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE, fd, 0);
    close(fd);
    if (address_ == MAP_FAILED) throw std::runtime_error("Cannot map fixture");
  }
  ~MappedFile() { munmap(address_, bytes_); }
  MappedFile(const MappedFile &) = delete;
  MappedFile &operator=(const MappedFile &) = delete;
  const float *data() const { return static_cast<const float *>(address_); }
 private:
  size_t bytes_;
  void *address_;
};

void check(int status) {
  if (status != 0) throw std::runtime_error(sirius_host_error());
}

// Model stable, padded executor datums. Each slab contains 64 rows, followed
// by at least one unused page. The four row alignments cycle through 0..3 bytes.
class ScatterFixture {
 public:
  explicit ScatterFixture(const float *fixture) {
    size_t page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    size_t slab_bytes = ((64 * stride + page - 1) / page + 1) * page;
    bytes_ = slab_bytes * (corpus_rows / 64);
    storage_ = mmap(nullptr, bytes_, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (storage_ == MAP_FAILED) throw std::runtime_error("Cannot allocate synthetic executor rows");
    for (int64_t i = 0; i < corpus_rows; ++i) {
      auto *address = static_cast<unsigned char *>(storage_) + i / 64 * slab_bytes
                    + i % 64 * stride + i % 4;
      std::memcpy(address, fixture + i * dims, dims * sizeof(float));
      rows[i] = address;
    }
  }
  ~ScatterFixture() { munmap(storage_, bytes_); }
  ScatterFixture(const ScatterFixture &) = delete;
  ScatterFixture &operator=(const ScatterFixture &) = delete;
  std::vector<const void *> rows = std::vector<const void *>(corpus_rows);
 private:
  static constexpr size_t stride = dims * sizeof(float) + 8;
  void *storage_;
  size_t bytes_;
};
}

int main(int argc, char **argv) try {
  const bool single_scatter = argc == 5 && std::strcmp(argv[4], "scatter-row") == 0;
  const bool scatter = single_scatter || (argc == 5 && std::strcmp(argv[4], "scatter") == 0);
  if (!(argc == 4 || scatter)) {
    std::fprintf(stderr, "Usage: %s corpus.bin queries.bin batch_rows [scatter|scatter-row] (0 = single row)\n", argv[0]);
    return 2;
  }
  char *end = nullptr;
  const int64_t capacity = std::strtol(argv[3], &end, 10);
  if (argv[3] == end || *end || capacity < 0 || capacity > 4096 ||
      (scatter ? capacity == 0 : capacity * dims * sizeof(float) > 4 * 1024 * 1024)) {
    throw std::invalid_argument("Invalid tile capacity for this fixture");
  }
  MappedFile corpus(argv[1], corpus_rows * dims * sizeof(float));
  MappedFile queries(argv[2], probes * dims * sizeof(float));
  const int64_t step = single_scatter ? 1 : std::max<int64_t>(1, capacity);
  std::vector<float> packed(scatter ? 0 : capacity * dims), scores(probes * k);
  std::vector<int64_t> indices(probes * k), ids(step);
  std::vector<oceanbase::pl::ObSiriusNeighbor> winners(probes * 2 * k);
  int64_t kept = 0;
  std::unique_ptr<ScatterFixture> fixture;
  std::vector<int64_t> order(corpus_rows);
  std::vector<const void *> rows(step);
  if (scatter) {
    fixture = std::make_unique<ScatterFixture>(corpus.data());
    std::iota(order.begin(), order.end(), 0);
    std::mt19937 rng(837);
    for (int64_t i = 0; i < corpus_rows; i += capacity) {
      std::shuffle(order.begin() + i, order.begin() + std::min(i + capacity, corpus_rows), rng);
    }
  }
  for (int run = 0; run < (scatter ? 5 : 3); ++run) {
    kept = 0;
    const auto start = std::chrono::steady_clock::now();
    void *gpu = nullptr;
    check(sirius_host_create(queries.data(), probes, dims, k, &gpu));
    std::unique_ptr<void, decltype(&sirius_host_destroy)> context(gpu, sirius_host_destroy);
    for (int64_t first = 0; first < corpus_rows; first += step) {
      const int64_t n = std::min(step, corpus_rows - first);
      for (int64_t j = 0; j < n; ++j) {
        if (scatter) {
          const int64_t physical = order[first + j];
          // Keep ID order independent of address order even after the GPU
          // bridge sorts its pointer directory for deterministic cutoff ties.
          ids[j] = ((physical * 8191 + 17) % corpus_rows - corpus_rows / 2) * 1000003;
          rows[j] = fixture->rows[physical];
        } else {
          ids[j] = first + j;
        }
      }
      const float *input = corpus.data() + first * dims;
      if (single_scatter) {
        check(sirius_host_search_row(gpu, rows[0], indices.data(), scores.data()));
      } else if (scatter) {
        check(sirius_host_search_rows(gpu, rows.data(), ids.data(), n, indices.data(), scores.data()));
      } else if (capacity == 0) {
        check(sirius_host_search_row(gpu, input, indices.data(), scores.data()));
      } else {
        std::memcpy(packed.data(), input, n * dims * sizeof(float));
        check(sirius_host_search(gpu, packed.data(), n, indices.data(), scores.data()));
      }
      if (!oceanbase::pl::merge_sirius_topk_tile(probes, k, n, ids.data(), indices.data(),
                                                 scores.data(), winners.data(), kept)) {
        throw std::runtime_error("Invalid GPU result");
      }
    }
    context.reset();
    const auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start);
    std::fprintf(stderr, "run=%d elapsed_ms=%.3f\n", run, ms.count());
  }
  for (int64_t q = 0; q < probes; ++q) {
    for (int64_t j = 0; j < kept; ++j) {
      const auto &hit = winners[q * 2 * k + j];
      std::printf("%ld,%ld,%.9g\n", q, hit.id_, hit.distance_);
    }
  }
  return 0;
} catch (const std::exception &e) {
  std::fprintf(stderr, "%s\n", e.what());
  return 1;
}
