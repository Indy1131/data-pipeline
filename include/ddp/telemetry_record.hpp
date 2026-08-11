#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace ddp {

// Fixed-width, SIMD-friendly telemetry record.
// Layout is intentionally 64 bytes so AVX2 can load a whole record per YMM register.
struct alignas(64) TelemetryRecord {
  std::uint64_t timestamp_ns;  // event time (nanoseconds since epoch)
  std::uint32_t device_id;     // source device
  std::uint32_t metric_id;     // metric channel
  float values[4];             // up to four float samples
  std::uint32_t flags;         // bit flags (reserved for pipeline stages)
  std::uint32_t padding;       // keep layout explicit before checksum
  std::uint64_t checksum;      // simple integrity word over preceding bytes
};

static_assert(sizeof(TelemetryRecord) == 64, "TelemetryRecord must be exactly 64 bytes");
static_assert(alignof(TelemetryRecord) == 64, "TelemetryRecord must be 64-byte aligned");
static_assert(std::is_trivially_copyable_v<TelemetryRecord>,
              "TelemetryRecord must be trivially copyable for mmap / SIMD loads");
static_assert(offsetof(TelemetryRecord, timestamp_ns) == 0);
static_assert(offsetof(TelemetryRecord, device_id) == 8);
static_assert(offsetof(TelemetryRecord, metric_id) == 12);
static_assert(offsetof(TelemetryRecord, values) == 16);
static_assert(offsetof(TelemetryRecord, flags) == 32);
static_assert(offsetof(TelemetryRecord, padding) == 36);
static_assert(offsetof(TelemetryRecord, checksum) == 40);

// FNV-1a over the first 40 bytes (everything except checksum).
inline std::uint64_t compute_record_checksum(const TelemetryRecord& rec) noexcept {
  constexpr std::uint64_t kOffset = 14695981039346656037ULL;
  constexpr std::uint64_t kPrime = 1099511628211ULL;

  std::uint64_t hash = kOffset;
  const auto* bytes = reinterpret_cast<const std::uint8_t*>(&rec);
  for (std::size_t i = 0; i < offsetof(TelemetryRecord, checksum); ++i) {
    hash ^= static_cast<std::uint64_t>(bytes[i]);
    hash *= kPrime;
  }
  return hash;
}

inline void finalize_record(TelemetryRecord& rec) noexcept {
  rec.padding = 0;
  rec.checksum = compute_record_checksum(rec);
}

inline bool verify_record(const TelemetryRecord& rec) noexcept {
  return rec.checksum == compute_record_checksum(rec);
}

}  // namespace ddp
