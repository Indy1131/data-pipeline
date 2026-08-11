#include "ddp/lockfree_ring_buffer.hpp"
#include "ddp/mutex_queue.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <numeric>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

struct TimedItem {
  std::uint64_t seq = 0;
  std::chrono::steady_clock::time_point enqueued_at{};
};

struct Percentiles {
  double p50_ns = 0;
  double p99_ns = 0;
  double mean_ns = 0;
  double min_ns = 0;
  double max_ns = 0;
};

struct BenchResult {
  std::string backend;
  double wall_sec = 0;
  double ops_per_sec = 0;
  Percentiles latency{};
};

Percentiles compute_percentiles(std::vector<double>& samples_ns) {
  Percentiles out;
  if (samples_ns.empty()) {
    return out;
  }

  std::sort(samples_ns.begin(), samples_ns.end());
  const auto n = samples_ns.size();
  auto at = [&](double pct) -> double {
    if (n == 1) {
      return samples_ns.front();
    }
    const double idx = pct * static_cast<double>(n - 1);
    const auto lo = static_cast<std::size_t>(idx);
    const auto hi = std::min(lo + 1, n - 1);
    const double frac = idx - static_cast<double>(lo);
    return samples_ns[lo] * (1.0 - frac) + samples_ns[hi] * frac;
  };

  out.min_ns = samples_ns.front();
  out.max_ns = samples_ns.back();
  out.p50_ns = at(0.50);
  out.p99_ns = at(0.99);
  out.mean_ns =
      std::accumulate(samples_ns.begin(), samples_ns.end(), 0.0) / static_cast<double>(n);
  return out;
}

void print_usage(const char* argv0) {
  std::cerr << "Usage: " << argv0
            << " [--backend mutex|lockfree|compare] [--ops <N>] [--capacity <N>] "
               "[--warmup <N>]\n"
            << "\n"
            << "  Producer/consumer enqueue->dequeue latency harness.\n"
            << "\n"
            << "  --backend   mutex | lockfree | compare (default: compare)\n"
            << "  --ops       Timed operations after warmup (default: 200000)\n"
            << "  --capacity  Bounded queue capacity (default: 1024)\n"
            << "  --warmup    Warmup operations discarded (default: 20000)\n";
}

bool parse_u64(std::string_view text, std::uint64_t& out) {
  char* end = nullptr;
  errno = 0;
  const unsigned long long value = std::strtoull(text.data(), &end, 10);
  if (errno != 0 || end == text.data() || *end != '\0') {
    return false;
  }
  out = static_cast<std::uint64_t>(value);
  return true;
}

void print_result(const BenchResult& r, std::uint64_t ops, std::uint64_t warmup,
                  std::uint64_t capacity) {
  std::cout << "backend=" << r.backend << "\n"
            << "ops=" << ops << "\n"
            << "warmup=" << warmup << "\n"
            << "capacity=" << capacity << "\n"
            << "wall_sec=" << r.wall_sec << "\n"
            << "throughput_ops_per_sec=" << r.ops_per_sec << "\n"
            << "latency_ns_min=" << r.latency.min_ns << "\n"
            << "latency_ns_p50=" << r.latency.p50_ns << "\n"
            << "latency_ns_p99=" << r.latency.p99_ns << "\n"
            << "latency_ns_mean=" << r.latency.mean_ns << "\n"
            << "latency_ns_max=" << r.latency.max_ns << "\n";
}

BenchResult run_mutex(std::uint64_t ops, std::uint64_t warmup, std::uint64_t capacity) {
  const std::uint64_t total = warmup + ops;
  ddp::MutexQueue<TimedItem> queue(static_cast<std::size_t>(capacity));
  std::vector<double> latencies_ns;
  latencies_ns.reserve(static_cast<std::size_t>(ops));

  std::uint64_t consumed = 0;
  std::uint64_t checksum = 0;

  std::thread consumer([&] {
    while (auto item = queue.pop()) {
      const auto now = std::chrono::steady_clock::now();
      const auto delta =
          std::chrono::duration<double, std::nano>(now - item->enqueued_at).count();
      if (item->seq >= warmup) {
        latencies_ns.push_back(delta);
      }
      checksum += item->seq;
      ++consumed;
      if (consumed >= total) {
        break;
      }
    }
  });

  const auto wall_start = std::chrono::steady_clock::now();
  for (std::uint64_t seq = 0; seq < total; ++seq) {
    TimedItem item;
    item.seq = seq;
    item.enqueued_at = std::chrono::steady_clock::now();
    if (!queue.push(std::move(item))) {
      throw std::runtime_error("mutex queue closed unexpectedly during push");
    }
  }
  consumer.join();
  const auto wall_end = std::chrono::steady_clock::now();

  if (consumed != total || latencies_ns.size() != ops) {
    throw std::runtime_error("mutex bench consistency error");
  }
  const auto expected_sum = (total - 1) * total / 2;
  if (checksum != expected_sum) {
    throw std::runtime_error("mutex bench checksum mismatch");
  }

  BenchResult result;
  result.backend = "mutex";
  result.wall_sec = std::chrono::duration<double>(wall_end - wall_start).count();
  result.ops_per_sec =
      result.wall_sec > 0.0 ? static_cast<double>(total) / result.wall_sec : 0.0;
  result.latency = compute_percentiles(latencies_ns);
  return result;
}

BenchResult run_lockfree(std::uint64_t ops, std::uint64_t warmup, std::uint64_t capacity) {
  const std::uint64_t total = warmup + ops;
  ddp::SpscRingBuffer<TimedItem> ring(static_cast<std::size_t>(capacity));
  std::vector<double> latencies_ns;
  latencies_ns.reserve(static_cast<std::size_t>(ops));

  std::atomic<bool> producer_done{false};
  std::uint64_t consumed = 0;
  std::uint64_t checksum = 0;

  std::thread consumer([&] {
    TimedItem item;
    for (;;) {
      if (ring.try_pop(item)) {
        const auto now = std::chrono::steady_clock::now();
        const auto delta =
            std::chrono::duration<double, std::nano>(now - item.enqueued_at).count();
        if (item.seq >= warmup) {
          latencies_ns.push_back(delta);
        }
        checksum += item.seq;
        ++consumed;
        if (consumed >= total) {
          break;
        }
      } else if (producer_done.load(std::memory_order_acquire) && consumed >= total) {
        break;
      } else if (producer_done.load(std::memory_order_acquire) &&
                 !ring.try_pop(item)) {
        // Producer finished and ring drained (or raced); re-check once more above.
        if (consumed >= total) {
          break;
        }
        // If still short, keep spinning briefly until remaining items arrive.
      } else {
#if defined(__x86_64__) || defined(_M_X64)
        __builtin_ia32_pause();
#else
        std::this_thread::yield();
#endif
      }
    }
  });

  const auto wall_start = std::chrono::steady_clock::now();
  for (std::uint64_t seq = 0; seq < total; ++seq) {
    TimedItem item;
    item.seq = seq;
    item.enqueued_at = std::chrono::steady_clock::now();
    while (!ring.try_push(std::move(item))) {
#if defined(__x86_64__) || defined(_M_X64)
      __builtin_ia32_pause();
#else
      std::this_thread::yield();
#endif
      // try_push only moves on success; refresh stamp after a full-ring spin.
      item.enqueued_at = std::chrono::steady_clock::now();
    }
  }
  producer_done.store(true, std::memory_order_release);
  consumer.join();
  const auto wall_end = std::chrono::steady_clock::now();

  if (consumed != total || latencies_ns.size() != ops) {
    throw std::runtime_error("lockfree bench consistency error");
  }
  const auto expected_sum = (total - 1) * total / 2;
  if (checksum != expected_sum) {
    throw std::runtime_error("lockfree bench checksum mismatch");
  }

  BenchResult result;
  result.backend = "lockfree";
  result.wall_sec = std::chrono::duration<double>(wall_end - wall_start).count();
  result.ops_per_sec =
      result.wall_sec > 0.0 ? static_cast<double>(total) / result.wall_sec : 0.0;
  result.latency = compute_percentiles(latencies_ns);
  return result;
}

}  // namespace

int main(int argc, char** argv) {
  std::uint64_t ops = 200000;
  std::uint64_t capacity = 1024;
  std::uint64_t warmup = 20000;
  std::string backend = "compare";

  for (int i = 1; i < argc; ++i) {
    const std::string_view arg = argv[i];
    auto need_value = [&](const char* name) -> std::string_view {
      if (i + 1 >= argc) {
        std::cerr << "missing value for " << name << "\n";
        std::exit(2);
      }
      return argv[++i];
    };

    if (arg == "--help" || arg == "-h") {
      print_usage(argv[0]);
      return 0;
    }
    if (arg == "--ops") {
      if (!parse_u64(need_value("--ops"), ops) || ops == 0) {
        std::cerr << "invalid --ops\n";
        return 2;
      }
    } else if (arg == "--capacity") {
      if (!parse_u64(need_value("--capacity"), capacity) || capacity == 0) {
        std::cerr << "invalid --capacity\n";
        return 2;
      }
    } else if (arg == "--warmup") {
      if (!parse_u64(need_value("--warmup"), warmup)) {
        std::cerr << "invalid --warmup\n";
        return 2;
      }
    } else if (arg == "--backend") {
      backend = std::string(need_value("--backend"));
      if (backend != "mutex" && backend != "lockfree" && backend != "compare") {
        std::cerr << "invalid --backend (expected mutex|lockfree|compare)\n";
        return 2;
      }
    } else {
      std::cerr << "unknown argument: " << arg << "\n";
      print_usage(argv[0]);
      return 2;
    }
  }

  try {
    if (backend == "mutex") {
      print_result(run_mutex(ops, warmup, capacity), ops, warmup, capacity);
      return 0;
    }
    if (backend == "lockfree") {
      const auto result = run_lockfree(ops, warmup, capacity);
      print_result(result, ops, warmup, capacity);
      std::cout << "ring_capacity="
                << ddp::detail::next_power_of_two(static_cast<std::size_t>(capacity)) << "\n";
      return 0;
    }

    // compare
    const BenchResult mutex = run_mutex(ops, warmup, capacity);
    const BenchResult lockfree = run_lockfree(ops, warmup, capacity);
    print_result(mutex, ops, warmup, capacity);
    std::cout << "---\n";
    print_result(lockfree, ops, warmup, capacity);

    const double p50_reduction_pct =
        mutex.latency.p50_ns > 0.0
            ? (1.0 - (lockfree.latency.p50_ns / mutex.latency.p50_ns)) * 100.0
            : 0.0;
    const double p99_reduction_pct =
        mutex.latency.p99_ns > 0.0
            ? (1.0 - (lockfree.latency.p99_ns / mutex.latency.p99_ns)) * 100.0
            : 0.0;
    const double mean_reduction_pct =
        mutex.latency.mean_ns > 0.0
            ? (1.0 - (lockfree.latency.mean_ns / mutex.latency.mean_ns)) * 100.0
            : 0.0;

    std::cout << "---\n"
              << "latency_p50_reduction_pct=" << p50_reduction_pct << "\n"
              << "latency_p99_reduction_pct=" << p99_reduction_pct << "\n"
              << "latency_mean_reduction_pct=" << mean_reduction_pct << "\n";
    return 0;
  } catch (const std::exception& ex) {
    std::cerr << "error: " << ex.what() << "\n";
    return 1;
  }
}
