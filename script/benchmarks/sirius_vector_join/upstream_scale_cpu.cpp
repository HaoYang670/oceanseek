// SPDX-License-Identifier: Apache-2.0
// Exact batched FP32 cosine Top-K on the scaled upstream fixture.
// A bounded CPU comparison of the search algorithm (outside the SQL engine).
#include "upstream_scale_dimensions.h"

#include <fcntl.h>
#include <immintrin.h>
#include <omp.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

// The binary CUDA environment supplies the LP64 OpenBLAS runtime without its development header.
extern "C" void openblas_set_num_threads(int);
extern "C" void cblas_sgemm(int, int, int, int, int, int, float, const float*, int, const float*,
                            int, float, float*, int);

namespace {
using Clock = std::chrono::steady_clock;
constexpr int dim = scale_dimensions;
constexpr int nq = 1000;
// On the wide fixture, reuse each 768 KiB document tile across all probes
// in one SGEMM call. Keep the upstream 18D tiling for its smaller dot products.
constexpr int doc_tile = dim == 768 ? 256 : 512;
constexpr int query_tile = dim == 768 ? nq : 64;
constexpr int io_rows = dim <= 18 ? 65536 : 8192;
constexpr size_t row_bytes = dim * sizeof(float);
constexpr int row_major = 101, no_trans = 111, trans = 112;
double elapsed(Clock::time_point begin) {
  return std::chrono::duration<double>(Clock::now() - begin).count();
}

struct File {
  int fd;
  File(const File&) = delete;
  File& operator=(const File&) = delete;
  explicit File(const char* name) : fd(open(name, O_RDONLY | O_CLOEXEC)) {
    if (fd < 0) throw std::runtime_error(std::string(name) + ": " + strerror(errno));
  }
  ~File() { close(fd); }
  uint64_t size() const {
    struct stat st {};
    if (fstat(fd, &st) < 0) throw std::runtime_error("fstat failed");
    return st.st_size;
  }
  void read(float* dst, int64_t row, size_t count) const {
    size_t n = count * row_bytes;
    auto p = reinterpret_cast<char*>(dst);
    off_t off = row * row_bytes;
    while (n) {
      ssize_t k = pread(fd, p, n, off);
      if (k < 0 && errno == EINTR) continue;
      if (k <= 0) throw std::runtime_error("incomplete corpus read");
      p += k;
      off += k;
      n -= k;
    }
  }
};

struct Mapping {
  Mapping(const Mapping&) = delete;
  Mapping& operator=(const Mapping&) = delete;
  float* ptr = nullptr;
  size_t bytes;
  explicit Mapping(size_t n) : bytes(n) {
    if (bytes) {
      void* p = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
      if (p == MAP_FAILED) throw std::runtime_error("host prefix allocation failed");
      ptr = static_cast<float*>(p);
    }
  }
  ~Mapping() {
    if (ptr) munmap(ptr, bytes);
  }
};

void unit(float* row) {
  double norm2 = 0;
  for (int j = 0; j < dim; ++j) norm2 += static_cast<double>(row[j]) * row[j];
  const double scale = 1.0 / std::sqrt(norm2);
  for (int j = 0; j < dim; ++j) row[j] = static_cast<float>(row[j] * scale);
}

struct Neighbor {
  float score = -std::numeric_limits<float>::infinity();
  int64_t id = std::numeric_limits<int64_t>::max();

  bool better_than(const Neighbor& other) const {
    return score > other.score || (score == other.score && id < other.id);
  }

  float distance() const { return std::clamp(1.f - score, 0.f, 2.f); }
};

using Ranking = std::array<Neighbor, scale_k>;
using Winners = std::vector<Ranking>;

void insert(Ranking& best, Neighbor candidate) {
  if (!candidate.better_than(best.back())) return;
  int rank = scale_k - 1;
  while (rank > 0 && candidate.better_than(best[rank - 1])) {
    best[rank] = best[rank - 1];
    --rank;
  }
  best[rank] = candidate;
}

struct Worker {
  Winners best = Winners(nq);
  std::vector<float> scores = std::vector<float>(doc_tile * query_tile);
};

void update(const float* s, int count, int64_t first, Ranking& best) {
  if constexpr (scale_k > 1) {
    // The cutoff can only rise while processing a tile. Include ties because
    // the lower document ID wins. Recheck each candidate against the current cutoff.
    const __m256 cutoff = _mm256_set1_ps(best.back().score);
    int j = 0;
    for (; j + 8 <= count; j += 8) {
      const __m256 scores = _mm256_loadu_ps(s + j);
      unsigned mask = _mm256_movemask_ps(_mm256_cmp_ps(scores, cutoff, _CMP_GE_OQ));
      while (mask) {
        const int index = j + __builtin_ctz(mask);
        insert(best, {s[index], first + index + 1});
        mask &= mask - 1;
      }
    }
    for (; j < count; ++j) insert(best, {s[j], first + j + 1});
    return;
  }

  // Most tiles cannot beat the accumulated winner. Reduce in SIMD and locate
  // the first maximizing document only for a tile that may improve the result.
  __m256 m = _mm256_set1_ps(-std::numeric_limits<float>::infinity());
  int j = 0;
  for (; j + 8 <= count; j += 8) m = _mm256_max_ps(m, _mm256_loadu_ps(s + j));
  alignas(32) float lanes[8];
  _mm256_store_ps(lanes, m);
  float value = *std::max_element(lanes, lanes + 8);
  for (; j < count; ++j) value = std::max(value, s[j]);
  if (value >= best.front().score) {
    const float* where = std::find(s, s + count, value);
    if (where != s + count) insert(best, {value, first + (where - s) + 1});
  }
}

void search(const float* docs, int count, int64_t first, const float* probes,
            std::vector<Worker>& workers) {
#pragma omp parallel for schedule(static)
  for (int base = 0; base < count; base += doc_tile) {
    Worker& w = workers[omp_get_thread_num()];
    int n = std::min(doc_tile, count - base);
    for (int q = 0; q < nq; q += query_tile) {
      int nqt = std::min(nq - q, query_tile);
      cblas_sgemm(row_major, no_trans, trans, nqt, n, dim, 1.f, probes + q * dim, dim,
                  docs + base * dim, dim, 0.f, w.scores.data(), n);
      for (int i = 0; i < nqt; ++i) update(w.scores.data() + i * n, n, first + base, w.best[q + i]);
    }
  }
}

uint64_t read_metric(const char* file, const char* key) {
  std::ifstream input(file);
  for (std::string line; std::getline(input, line);) {
    std::istringstream fields(line);
    std::string name;
    uint64_t value;
    if (fields >> name >> value && name == key) return value;
  }
  throw std::runtime_error(std::string("missing ") + key + " in " + file);
}

// Reuse two small tail buffers. During a cold sweep, the reader puts resident
// rows directly into their long-lived mapping. Following sweeps can scan those
// rows from RAM while the first tail block is fetched in the background.
class ReadAhead {
  struct Slot {
    std::vector<float> tail;
    bool ready = false;
  };
  std::array<Slot, 2> slots_;
  std::mutex mutex_;
  std::condition_variable changed_;
  bool stopped_ = false;
  std::exception_ptr error_;
  std::thread thread_;

 public:
  double read_seconds = 0;
  ReadAhead(const File& file, int64_t first, int64_t rows, float* cache, int64_t cache_rows) {
    // Fully resident trials read directly into the mapping and need no streaming buffers.
    if (cache_rows < rows)
      for (auto& slot : slots_) slot.tail.resize(io_rows * dim);
    thread_ = std::thread([this, &file, first, rows, cache, cache_rows] {
      try {
        unsigned step = 0;
        for (int64_t at = first; at < rows; at += io_rows, ++step) {
          Slot& s = slots_[step % slots_.size()];
          {
            std::unique_lock guard(mutex_);
            changed_.wait(guard, [&] { return stopped_ || !s.ready; });
            if (stopped_) return;
          }
          const int n = static_cast<int>(std::min<int64_t>(rows - at, io_rows));
          float* target = at < cache_rows ? cache + at * dim : s.tail.data();
          auto start = Clock::now();
          file.read(target, at, n);
          read_seconds += elapsed(start);
          {
            std::lock_guard guard(mutex_);
            s.ready = true;
          }
          changed_.notify_all();
        }
      } catch (...) {
        {
          std::lock_guard guard(mutex_);
          error_ = std::current_exception();
        }
        changed_.notify_all();
      }
    });
  }
  float* get(unsigned step) {
    Slot& s = slots_[step % slots_.size()];
    std::unique_lock guard(mutex_);
    changed_.wait(guard, [&] { return s.ready || error_; });
    if (error_) std::rethrow_exception(error_);
    return s.tail.data();
  }
  void release(unsigned step) {
    {
      std::lock_guard guard(mutex_);
      slots_[step % slots_.size()].ready = false;
    }
    changed_.notify_all();
  }
  ~ReadAhead() {
    {
      std::lock_guard guard(mutex_);
      stopped_ = true;
    }
    changed_.notify_all();
    thread_.join();
  }
};

struct Trial {
  double seconds, read_s, wait_s, normalize_s, kernel_s;
  uint64_t read_bytes, system_read_bytes, system_write_bytes;
  Winners best;
  size_t resident_pages = 0;
  uint64_t vm_swap_kib = 0;
  long major_faults = 0;
};
size_t verify_resident(const Mapping& cache) {
  const size_t page_size = sysconf(_SC_PAGESIZE);
  std::vector<unsigned char> pages((cache.bytes + page_size - 1) / page_size);
  if (mincore(cache.ptr, cache.bytes, pages.data()) != 0)
    throw std::runtime_error(std::string("mincore: ") + strerror(errno));
  for (unsigned char entry : pages)
    if (!(entry & 1)) throw std::runtime_error("a normalized corpus page is absent");
  return pages.size();
}
long major_faults() {
  struct rusage usage {};
  if (getrusage(RUSAGE_SELF, &usage) != 0) throw std::runtime_error("getrusage failed");
  return usage.ru_majflt;
}
void print_array(std::ostream& out, const Winners& w, bool ids) {
  out << '[';
  for (int q = 0; q < nq; ++q) {
    if (q) out << ',';
    if constexpr (scale_k > 1) out << '[';
    for (int rank = 0; rank < scale_k; ++rank) {
      if (rank) out << ',';
      const Neighbor& hit = w[q][rank];
      if (ids)
        out << hit.id;
      else
        out << hit.distance();
    }
    if constexpr (scale_k > 1) out << ']';
  }
  out << ']';
}

int run(int argc, char** argv) {
  const bool require_resident = argc == 9 && std::string(argv[8]) == "--require-resident";
  if (argc != 8 && !require_resident)
    throw std::invalid_argument(
        "usage: cpu DOCS.f32 QUERIES.f32 ROWS WARM_RUNS CACHE_MIB THREADS OUT.json [--require-resident]");
  int64_t rows = std::stoll(argv[3]), warm = std::stoi(argv[4]), cache_mib = std::stoll(argv[5]);
  int threads = std::stoi(argv[6]);
  if (rows < scale_k || rows > INT32_MAX || warm < 0 || cache_mib < 0 || cache_mib > 65536 ||
      threads < 1 || threads > 64)
    throw std::invalid_argument("invalid shape, sample count, cache budget or thread count");
  File fd(argv[1]), qfd(argv[2]);
  if (fd.size() < rows * row_bytes || qfd.size() != nq * row_bytes)
    throw std::runtime_error("invalid fixture sizes");
  if (posix_fadvise(fd.fd, 0, rows * row_bytes, POSIX_FADV_SEQUENTIAL))
    throw std::runtime_error("fadvise failed");
  std::vector<float> probes(nq * dim);
  qfd.read(probes.data(), 0, nq);  // Both backends start with the same prepared probe matrix.
  const auto cold_start = Clock::now();
  openblas_set_num_threads(1);
  omp_set_dynamic(0);
  omp_set_num_threads(threads);
  int64_t cache_rows = std::min(rows, static_cast<int64_t>((cache_mib * 1024 * 1024) / row_bytes));
  if (cache_rows < rows) cache_rows = cache_rows / io_rows * io_rows;
  const uint64_t cache_bytes = cache_rows * row_bytes;
  if (require_resident && cache_rows != rows)
    throw std::runtime_error("cache budget must retain the entire normalized corpus");
  const uint64_t available = read_metric("/proc/meminfo", "MemAvailable:") * 1024;
  if (cache_bytes && (cache_bytes > available || available - cache_bytes < (uint64_t{3} << 30)))
    throw std::runtime_error("insufficient available RAM for the chosen prefix and 3 GiB reserve");
  Mapping cache(cache_bytes);
  const auto raw_probes = probes;
  std::vector<Worker> workers(threads);
  std::vector<Trial> trials;
  trials.reserve(warm + 1);
  for (int trial = 0; trial <= warm; ++trial) {
    // The preceding sweep's mincore check validated every page before the next sweep.
    const long faults_before = require_resident ? major_faults() : 0;
    const auto start = (trial == 0 ? cold_start : Clock::now());
    const uint64_t io_before = read_metric("/proc/self/io", "read_bytes:");
    const uint64_t writes_before = read_metric("/proc/self/io", "write_bytes:");
    probes = raw_probes;
    for (int i = 0; i < nq; ++i) unit(probes.data() + i * dim);
    for (auto& w : workers) std::fill(w.best.begin(), w.best.end(), Ranking{});
    double read_s = 0, wait_s = 0, norm_s = 0, compute_s = 0;
    const int64_t first_disk = trial == 0 ? 0 : cache_rows;
    const uint64_t rb = (rows - first_disk) * row_bytes;
    {
      ReadAhead reader(fd, first_disk, rows, cache.ptr, cache_rows);
      unsigned step = 0;
      for (int64_t base = 0; base < rows; base += io_rows) {
        const int n = static_cast<int>(std::min<int64_t>(io_rows, rows - base));
        float* data = nullptr;
        if (base >= first_disk) {
          auto t = Clock::now();
          float* tail = reader.get(step);
          wait_s += elapsed(t);
          data = (base < cache_rows ? cache.ptr + base * dim : tail);
          t = Clock::now();
#pragma omp parallel for schedule(static)
          for (int i = 0; i < n; ++i) unit(data + i * dim);
          norm_s += elapsed(t);
        } else {
          data = cache.ptr + base * dim;
        }
        auto t = Clock::now();
        search(data, n, base, probes.data(), workers);
        compute_s += elapsed(t);
        if (base >= first_disk) reader.release(step++);
      }
      // The final publish/get mutex pair makes all reader updates visible here.
      read_s = reader.read_seconds;
    }
    Winners best(nq);
    for (const auto& w : workers)
      for (int q = 0; q < nq; ++q)
        for (const auto& hit : w.best[q]) insert(best[q], hit);
    for (auto& ranking : best) {
      for (const auto& hit : ranking)
        if (hit.id < 1 || hit.id > rows || !std::isfinite(hit.score))
          throw std::runtime_error("invalid CPU winner");
      // Distinct FP32 scores can round to the same returned cosine distance.
      if constexpr (scale_k > 1) {
        std::sort(ranking.begin(), ranking.end(), [](const Neighbor& a, const Neighbor& b) {
          if (a.distance() == b.distance()) return a.id < b.id;
          return a.distance() < b.distance();
        });
      }
    }
    const double seconds = elapsed(start);
    const uint64_t system_read = read_metric("/proc/self/io", "read_bytes:") - io_before;
    const uint64_t system_write = read_metric("/proc/self/io", "write_bytes:") - writes_before;
    trials.push_back({seconds, read_s, wait_s, norm_s, compute_s, rb, system_read, system_write, std::move(best)});
    if (require_resident) {
      auto& result = trials.back();
      result.major_faults = major_faults() - faults_before;
      result.vm_swap_kib = read_metric("/proc/self/status", "VmSwap:");
      result.resident_pages = verify_resident(cache);
      if (result.vm_swap_kib || system_write || (trial > 0 && (result.major_faults || rb || system_read)))
        throw std::runtime_error("CPU no-spill verification failed");
    }
    std::cerr << "sweep=" << trial << " seconds=" << seconds << " read=" << read_s
              << " norm=" << norm_s << " compute=" << compute_s << " wait=" << wait_s
              << " physical_io=" << system_read << std::endl;
  }
  std::ofstream out(argv[7]);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out << std::setprecision(10) << "{\"rows\":" << rows << ",\"queries\":" << nq
      << ",\"dimensions\":" << dim << ",\"top_k\":" << scale_k << ",\"threads\":" << threads
      << ",\"resident_rows\":" << cache_rows << ",\"resident_bytes\":" << cache_rows * row_bytes
      << ",\"sweeps\":[";
  for (size_t i = 0; i < trials.size(); ++i) {
    if (i) out << ',';
    const auto& v = trials[i];
    out << "{\"seconds\":" << v.seconds << ",\"read_s\":" << v.read_s
        << ",\"normalize_s\":" << v.normalize_s << ",\"kernel_s\":" << v.kernel_s
        << ",\"wait_s\":" << v.wait_s << ",\"read_bytes\":" << v.read_bytes
        << ",\"system_read_bytes\":" << v.system_read_bytes
        << ",\"system_write_bytes\":" << v.system_write_bytes;
    if (require_resident)
      out << ",\"resident_pages\":" << v.resident_pages << ",\"vm_swap_kib\":" << v.vm_swap_kib
          << ",\"major_faults\":" << v.major_faults;
    out << ",\"ids\":";
    print_array(out, v.best, true);
    out << ",\"distances\":";
    print_array(out, v.best, false);
    out << '}';
  }
  struct rusage ru {};
  getrusage(RUSAGE_SELF, &ru);
  out << "],\"max_rss_kib\":" << ru.ru_maxrss << "}\n";
  return 0;
}
}  // namespace

int main(int argc, char** argv) {
  try {
    return run(argc, argv);
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
