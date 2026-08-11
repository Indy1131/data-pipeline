#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <new>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace ddp {

namespace detail {

inline constexpr std::size_t cache_line_size() noexcept {
  return 64;
}

inline bool is_power_of_two(std::size_t value) noexcept {
  return value != 0 && (value & (value - 1)) == 0;
}

inline std::size_t next_power_of_two(std::size_t value) noexcept {
  if (value <= 1) {
    return 1;
  }
  --value;
  value |= value >> 1;
  value |= value >> 2;
  value |= value >> 4;
  value |= value >> 8;
  value |= value >> 16;
  value |= value >> 32;
  return value + 1;
}

}  // namespace detail

// Single-producer / single-consumer bounded ring buffer.
// Capacity is rounded up to the next power of two. Indices are cache-line
// padded to avoid false sharing between producer and consumer.
template <typename T>
class SpscRingBuffer {
 public:
  explicit SpscRingBuffer(std::size_t min_capacity)
      : capacity_(detail::next_power_of_two(min_capacity)),
        mask_(capacity_ - 1),
        slots_(capacity_) {
    if (min_capacity == 0) {
      throw std::invalid_argument("SpscRingBuffer capacity must be > 0");
    }
  }

  SpscRingBuffer(const SpscRingBuffer&) = delete;
  SpscRingBuffer& operator=(const SpscRingBuffer&) = delete;

  [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }

  // Producer only. Returns false if the ring is full (value is not consumed).
  [[nodiscard]] bool try_push(T&& value) {
    const std::size_t write = write_idx_.load(std::memory_order_relaxed);
    const std::size_t next = (write + 1) & mask_;
    if (next == read_idx_.load(std::memory_order_acquire)) {
      return false;  // full
    }

    slots_[write] = std::move(value);
    write_idx_.store(next, std::memory_order_release);
    return true;
  }

  [[nodiscard]] bool try_push(const T& value) {
    const std::size_t write = write_idx_.load(std::memory_order_relaxed);
    const std::size_t next = (write + 1) & mask_;
    if (next == read_idx_.load(std::memory_order_acquire)) {
      return false;  // full
    }

    slots_[write] = value;
    write_idx_.store(next, std::memory_order_release);
    return true;
  }

  // Consumer only. Returns false if the ring is empty.
  [[nodiscard]] bool try_pop(T& out) {
    const std::size_t read = read_idx_.load(std::memory_order_relaxed);
    if (read == write_idx_.load(std::memory_order_acquire)) {
      return false;  // empty
    }

    out = std::move(slots_[read]);
    read_idx_.store((read + 1) & mask_, std::memory_order_release);
    return true;
  }

  // Approximate size; safe for diagnostics, not for synchronization.
  [[nodiscard]] std::size_t size_approx() const noexcept {
    const std::size_t write = write_idx_.load(std::memory_order_acquire);
    const std::size_t read = read_idx_.load(std::memory_order_acquire);
    return (write - read) & mask_;
  }

 private:
  const std::size_t capacity_;
  const std::size_t mask_;
  std::vector<T> slots_;

  alignas(detail::cache_line_size()) std::atomic<std::size_t> write_idx_{0};
  alignas(detail::cache_line_size()) std::atomic<std::size_t> read_idx_{0};
};

static_assert(std::is_same_v<decltype(detail::next_power_of_two(3)), std::size_t>);

}  // namespace ddp
