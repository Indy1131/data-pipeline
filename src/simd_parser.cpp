#include "ddp/simd_parser.hpp"

#if defined(DDP_HAS_AVX2) && DDP_HAS_AVX2
#include <immintrin.h>
#endif

namespace ddp {
namespace {

inline void accumulate_one(ParseStats& stats, const TelemetryRecord& rec,
                           bool verify_checksums) noexcept {
  stats.device_id_sum += rec.device_id;
  stats.metric_id_xor ^= rec.metric_id;
  stats.value_sum += static_cast<double>(rec.values[0]) + static_cast<double>(rec.values[1]) +
                     static_cast<double>(rec.values[2]) + static_cast<double>(rec.values[3]);
  if (verify_checksums && !verify_record(rec)) {
    ++stats.checksum_failures;
  }
  ++stats.records;
}

#if defined(DDP_HAS_AVX2) && DDP_HAS_AVX2

inline float hsum_ps(__m128 v) noexcept {
  const __m128 shuf = _mm_movehdup_ps(v);
  const __m128 sums = _mm_add_ps(v, shuf);
  const __m128 hi = _mm_movehl_ps(shuf, sums);
  return _mm_cvtss_f32(_mm_add_ss(sums, hi));
}

inline void accumulate_one_avx2(ParseStats& stats, const TelemetryRecord& rec,
                                bool verify_checksums) noexcept {
  // Zero-copy aligned load of the first 32 bytes: timestamp, device, metric, values.
  const __m256i lo = _mm256_load_si256(reinterpret_cast<const __m256i*>(&rec));
  const __m128i header = _mm256_castsi256_si128(lo);

  const auto device_id = static_cast<std::uint32_t>(_mm_extract_epi32(header, 2));
  const auto metric_id = static_cast<std::uint32_t>(_mm_extract_epi32(header, 3));

  // Float payload at bytes 16..31 — high 128 bits of the first YMM load.
  const __m128 value_vec = _mm_castsi128_ps(_mm256_extracti128_si256(lo, 1));
  const float local_sum = hsum_ps(value_vec);

  stats.device_id_sum += device_id;
  stats.metric_id_xor ^= metric_id;
  stats.value_sum += static_cast<double>(local_sum);

  if (verify_checksums && !verify_record(rec)) {
    ++stats.checksum_failures;
  }
  ++stats.records;
}

#endif

}  // namespace

bool simd_avx2_enabled() noexcept {
#if defined(DDP_HAS_AVX2) && DDP_HAS_AVX2
  return true;
#else
  return false;
#endif
}

ParseStats parse_records_scalar(std::span<const TelemetryRecord> records,
                                bool verify_checksums) noexcept {
  ParseStats stats;
  for (const TelemetryRecord& rec : records) {
    accumulate_one(stats, rec, verify_checksums);
  }
  return stats;
}

#if defined(DDP_HAS_AVX2) && DDP_HAS_AVX2

ParseStats parse_records_avx2(std::span<const TelemetryRecord> records,
                              bool verify_checksums) noexcept {
  ParseStats stats;
  const TelemetryRecord* ptr = records.data();
  const std::size_t n = records.size();

  std::size_t i = 0;
  for (; i + 4 <= n; i += 4) {
    accumulate_one_avx2(stats, ptr[i + 0], verify_checksums);
    accumulate_one_avx2(stats, ptr[i + 1], verify_checksums);
    accumulate_one_avx2(stats, ptr[i + 2], verify_checksums);
    accumulate_one_avx2(stats, ptr[i + 3], verify_checksums);
  }
  for (; i < n; ++i) {
    accumulate_one_avx2(stats, ptr[i], verify_checksums);
  }
  return stats;
}

#endif

ParseStats parse_records(std::span<const TelemetryRecord> records,
                         bool verify_checksums) noexcept {
#if defined(DDP_HAS_AVX2) && DDP_HAS_AVX2
  return parse_records_avx2(records, verify_checksums);
#else
  return parse_records_scalar(records, verify_checksums);
#endif
}

}  // namespace ddp
