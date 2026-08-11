#include "ddp/mmap_reader.hpp"

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <utility>

namespace ddp {

MmapReader::MmapReader(std::string_view path) : path_(path) {
  fd_ = ::open(path_.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd_ < 0) {
    throw std::runtime_error("failed to open file: " + path_);
  }

  struct stat st {};
  if (::fstat(fd_, &st) != 0) {
    close();
    throw std::runtime_error("failed to stat file: " + path_);
  }

  if (st.st_size < 0) {
    close();
    throw std::runtime_error("negative file size: " + path_);
  }

  size_ = static_cast<std::size_t>(st.st_size);
  if (size_ == 0) {
    // Empty file: leave data_ null; records() returns an empty span.
    return;
  }

  void* mapped = ::mmap(nullptr, size_, PROT_READ, MAP_PRIVATE, fd_, 0);
  if (mapped == MAP_FAILED) {
    close();
    throw std::runtime_error("mmap failed for file: " + path_);
  }

  data_ = static_cast<std::uint8_t*>(mapped);

  // Advise sequential scan for ETL ingest.
  (void)::madvise(data_, size_, MADV_SEQUENTIAL | MADV_WILLNEED);
}

MmapReader::~MmapReader() { close(); }

MmapReader::MmapReader(MmapReader&& other) noexcept
    : path_(std::move(other.path_)),
      fd_(other.fd_),
      data_(other.data_),
      size_(other.size_) {
  other.fd_ = -1;
  other.data_ = nullptr;
  other.size_ = 0;
}

MmapReader& MmapReader::operator=(MmapReader&& other) noexcept {
  if (this != &other) {
    close();
    path_ = std::move(other.path_);
    fd_ = other.fd_;
    data_ = other.data_;
    size_ = other.size_;
    other.fd_ = -1;
    other.data_ = nullptr;
    other.size_ = 0;
  }
  return *this;
}

std::span<const TelemetryRecord> MmapReader::records() const {
  if (size_ % sizeof(TelemetryRecord) != 0) {
    throw std::runtime_error("mmap file size is not a multiple of TelemetryRecord: " + path_);
  }

  const auto count = size_ / sizeof(TelemetryRecord);
  if (count == 0) {
    return {};
  }

  return {reinterpret_cast<const TelemetryRecord*>(data_), count};
}

void MmapReader::close() noexcept {
  if (data_ != nullptr && size_ > 0) {
    ::munmap(data_, size_);
  }
  data_ = nullptr;
  size_ = 0;

  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
}

}  // namespace ddp
