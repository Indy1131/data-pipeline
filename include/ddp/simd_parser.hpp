#pragma once

#include <cstddef>
#include <cstdint>
#include <span>

#include "ddp/telemetry_record.hpp"

namespace ddp {

struct ParseStats {
  std::uint64_t records = 0;
  std::uint64_t checksum_failures = 0;
  std::uint64_t device_id_sum = 0;
  std::uint64_t metric_id_xor = 0;
  double value_sum = 0.0;
};

// True when this translation unit was built with AVX2 support enabled.
[[nodiscard]] bool simd_avx2_enabled() noexcept;

// Zero-copy parse over mapped/in-place records (no per-record memcpy).
// Uses AVX2 when available at compile time; otherwise scalar.
[[nodiscard]] ParseStats parse_records(std::span<const TelemetryRecord> records,
                                       bool verify_checksums = false) noexcept;

[[nodiscard]] ParseStats parse_records_scalar(std::span<const TelemetryRecord> records,
                                              bool verify_checksums = false) noexcept;

#if defined(DDP_HAS_AVX2) && DDP_HAS_AVX2
[[nodiscard]] ParseStats parse_records_avx2(std::span<const TelemetryRecord> records,
                                            bool verify_checksums = false) noexcept;
#endif

}  // namespace ddp
