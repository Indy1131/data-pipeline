#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>

#include "ddp/telemetry_record.hpp"

namespace ddp {

// Read-only memory-mapped file view. Bytes are not copied into userspace buffers;
// callers iterate directly over the mapped region.
class MmapReader {
 public:
  explicit MmapReader(std::string_view path);
  ~MmapReader();

  MmapReader(const MmapReader&) = delete;
  MmapReader& operator=(const MmapReader&) = delete;

  MmapReader(MmapReader&& other) noexcept;
  MmapReader& operator=(MmapReader&& other) noexcept;

  [[nodiscard]] const std::uint8_t* data() const noexcept { return data_; }
  [[nodiscard]] std::size_t size() const noexcept { return size_; }
  [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
  [[nodiscard]] const std::string& path() const noexcept { return path_; }

  // Interprets the mapped bytes as a contiguous TelemetryRecord array.
  // Throws if the file size is not a multiple of sizeof(TelemetryRecord).
  [[nodiscard]] std::span<const TelemetryRecord> records() const;

 private:
  void close() noexcept;

  std::string path_;
  int fd_ = -1;
  std::uint8_t* data_ = nullptr;
  std::size_t size_ = 0;
};

}  // namespace ddp
