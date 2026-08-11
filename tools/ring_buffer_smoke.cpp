#include "ddp/lockfree_ring_buffer.hpp"

#include <atomic>
#include <cstdint>
#include <iostream>
#include <thread>
#include <vector>

// SPSC smoke test: push/pop N items with no loss and preserved order.
int main() {
  constexpr std::uint64_t kCount = 1'000'000;
  constexpr std::size_t kCapacity = 4096;

  ddp::SpscRingBuffer<std::uint64_t> ring(kCapacity);
  if (!ddp::detail::is_power_of_two(ring.capacity())) {
    std::cerr << "capacity is not power of two\n";
    return 1;
  }

  std::atomic<bool> producer_done{false};
  std::vector<std::uint64_t> received;
  received.reserve(static_cast<std::size_t>(kCount));

  std::thread consumer([&] {
    std::uint64_t value = 0;
    while (received.size() < kCount) {
      if (ring.try_pop(value)) {
        received.push_back(value);
      } else if (producer_done.load(std::memory_order_acquire)) {
        while (ring.try_pop(value)) {
          received.push_back(value);
        }
        break;
      } else {
#if defined(__x86_64__) || defined(_M_X64)
        __builtin_ia32_pause();
#else
        std::this_thread::yield();
#endif
      }
    }
  });

  for (std::uint64_t i = 0; i < kCount; ++i) {
    while (!ring.try_push(i)) {
#if defined(__x86_64__) || defined(_M_X64)
      __builtin_ia32_pause();
#else
      std::this_thread::yield();
#endif
    }
  }
  producer_done.store(true, std::memory_order_release);
  consumer.join();

  if (received.size() != kCount) {
    std::cerr << "lost items: got " << received.size() << " expected " << kCount << "\n";
    return 1;
  }

  for (std::uint64_t i = 0; i < kCount; ++i) {
    if (received[static_cast<std::size_t>(i)] != i) {
      std::cerr << "order mismatch at " << i << " value=" << received[static_cast<std::size_t>(i)]
                << "\n";
      return 1;
    }
  }

  std::cout << "ok count=" << kCount << " capacity=" << ring.capacity() << "\n";
  return 0;
}
