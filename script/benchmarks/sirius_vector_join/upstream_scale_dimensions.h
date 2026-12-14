// Build the fixture writer, CPU worker and FP64 oracle with the same vector width.
#pragma once

#ifndef OCEANSEEK_BENCH_DIMS
#define OCEANSEEK_BENCH_DIMS 18
#endif

inline constexpr int scale_dimensions = OCEANSEEK_BENCH_DIMS;
static_assert(scale_dimensions > 0 && scale_dimensions <= 16384);
