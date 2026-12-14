// Extend the six-decimal MT19937 stream in TestVectorIndexFreeze.with_base.
// Usage: upstream_scale_fixture OUTPUT.f32 ROWS SEED (use - for raw stdout).
// The raw file contains little-endian row-major FP32. Row i has document ID i+1.
// OUTPUT.f32.rows atomically publishes the number of complete rows to readers.
#include <algorithm>
#include <bit>
#include <cerrno>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

#include "upstream_scale_dimensions.h"

namespace {
constexpr uint64_t dimensions = scale_dimensions;
constexpr uint64_t chunk_rows = std::min<uint64_t>(100000, (16ULL << 20) / (dimensions * sizeof(float)));

uint64_t number(const char *text) {
  uint64_t value = 0;
  const char *end = text + std::strlen(text);
  auto parsed = std::from_chars(text, end, value);
  if (parsed.ec != std::errc{} || parsed.ptr != end) {
    throw std::invalid_argument("expected an unsigned decimal integer");
  }
  return value;
}

float coordinate(double value) {
  // The upstream C++20 fixture writes std::to_string(value) into SQL. Avoid
  // formatting and parsing billions of strings on the unambiguous fast path.
  // A double multiply by 1e6 introduces < 1.2e-10 error on [0,1]; near
  // a half-micro boundary defer to precisely the original decimal formatter.
  const double scaled = value * 1000000.0;
  const double rounded = std::nearbyint(scaled);
  if (std::abs(scaled - rounded) >= 0.5 - 1e-9) {
    return std::stof(std::to_string(value));
  }
  return static_cast<float>(rounded / 1000000.0);
}

void write_all(int fd, const float *values, size_t bytes) {
  const char *pos = reinterpret_cast<const char *>(values);
  while (bytes > 0) {
    const ssize_t size = write(fd, pos, bytes);
    if (size < 0 && errno == EINTR) continue;
    if (size <= 0) throw std::runtime_error("write: " + std::string(std::strerror(errno)));
    bytes -= size;
    pos += size;
  }
}

void publish(const std::string &marker, uint64_t rows) {
  const std::string tmp = marker + ".tmp";
  std::ofstream out(tmp);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out << rows << '\n';
  out.close();
  std::filesystem::rename(tmp, marker);
}

void generate(const std::string &path, uint64_t rows, uint32_t seed) {
  static_assert(std::endian::native == std::endian::little && sizeof(float) == 4 &&
                std::numeric_limits<float>::is_iec559);
  std::mt19937 rng(seed);
  std::uniform_real_distribution<> distribution;
  std::vector<float> chunk(std::min(rows, chunk_rows) * dimensions);
  const bool stream = path == "-";
  const std::string marker = path + ".rows";
  if (!stream && std::filesystem::exists(marker)) throw std::invalid_argument("output watermark already exists");
  const int fd = stream ? STDOUT_FILENO : open(path.c_str(), O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, 0600);
  if (fd < 0) throw std::runtime_error("open: " + std::string(std::strerror(errno)));
  try {
    for (uint64_t done = 0; done < rows;) {
      const uint64_t count = std::min(rows - done, chunk_rows);
      for (uint64_t i = 0; i < count * dimensions; ++i) chunk[i] = coordinate(distribution(rng));
      write_all(fd, chunk.data(), count * dimensions * sizeof(float));
      done += count;
      if (!stream) publish(marker, done);
    }
  } catch (...) {
    close(fd);
    throw;
  }
  if (close(fd) != 0) throw std::runtime_error("close: " + std::string(std::strerror(errno)));
}
} // namespace

int main(int argc, char **argv) {
  try {
    if (argc != 4) throw std::invalid_argument("usage: upstream_scale_fixture OUTPUT.f32|- ROWS SEED");
    const uint64_t rows = number(argv[2]), seed = number(argv[3]);
    if (rows == 0 || rows > std::numeric_limits<uint64_t>::max() / (dimensions * sizeof(float)) ||
        seed > std::numeric_limits<uint32_t>::max()) throw std::invalid_argument("invalid rows or seed");
    generate(argv[1], rows, static_cast<uint32_t>(seed));
    return 0;
  } catch (const std::exception &e) {
    std::fprintf(stderr, "%s\n", e.what());
    return 1;
  }
}
