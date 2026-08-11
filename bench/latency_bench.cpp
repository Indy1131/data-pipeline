#include "ddp/mutex_queue.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <numeric>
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
            << " [--ops <N>] [--capacity <N>] [--warmup <N>]\n"
            << "\n"
            << "  Mutex-queue producer/consumer latency baseline.\n"
            << "  Measures enqueue->dequeue handoff latency (steady_clock).\n"
            << "\n"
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

}  // namespace

int main(int argc, char** argv) {
  std::uint64_t ops = 200000;
  std::uint64_t capacity = 1024;
  std::uint64_t warmup = 20000;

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
    } else {
      std::cerr << "unknown argument: " << arg << "\n";
      print_usage(argv[0]);
      return 2;
    }
  }

  const std::uint64_t total = warmup + ops;
  ddp::MutexQueue<TimedItem> queue(static_cast<std::size_t>(capacity));
  std::vector<double> latencies_ns;
  latencies_ns.reserve(static_cast<std::size_t>(ops));

  std::uint64_t consumed = 0;
  std::uint64_t checksum = 0;

  std::thread consumer([&] {
    while (auto item = queue.pop()) {
      const auto now = std::chrono::steady_clock::now();
      const auto delta = std::chrono::duration<double, std::nano>(now - item->enqueued_at).count();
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
      std::cerr << "queue closed unexpectedly during push\n";
      return 1;
    }
  }
  consumer.join();
  const auto wall_end = std::chrono::steady_clock::now();

  if (consumed != total || latencies_ns.size() != ops) {
    std::cerr << "consistency error: consumed=" << consumed << " expected=" << total
              << " latency_samples=" << latencies_ns.size() << "\n";
    return 1;
  }

  const auto expected_sum = (total - 1) * total / 2;
  if (checksum != expected_sum) {
    std::cerr << "checksum mismatch\n";
    return 1;
  }

  const Percentiles pct = compute_percentiles(latencies_ns);
  const double wall_sec =
      std::chrono::duration<double>(wall_end - wall_start).count();
  const double ops_per_sec = wall_sec > 0.0 ? static_cast<double>(total) / wall_sec : 0.0;

  std::cout << "backend=mutex\n"
            << "ops=" << ops << "\n"
            << "warmup=" << warmup << "\n"
            << "capacity=" << capacity << "\n"
            << "wall_sec=" << wall_sec << "\n"
            << "throughput_ops_per_sec=" << ops_per_sec << "\n"
            << "latency_ns_min=" << pct.min_ns << "\n"
            << "latency_ns_p50=" << pct.p50_ns << "\n"
            << "latency_ns_p99=" << pct.p99_ns << "\n"
            << "latency_ns_mean=" << pct.mean_ns << "\n"
            << "latency_ns_max=" << pct.max_ns << "\n";

  return 0;
}
