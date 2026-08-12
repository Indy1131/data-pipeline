#include "ddp/aggregator.hpp"
#include "ddp/lockfree_ring_buffer.hpp"
#include "ddp/mmap_reader.hpp"
#include "ddp/mutex_queue.hpp"
#include "ddp/simd_parser.hpp"
#include "ddp/telemetry_record.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

struct RecordSlice {
  const ddp::TelemetryRecord* ptr = nullptr;
  std::uint32_t count = 0;
};

enum class Backend { Lockfree, Mutex };
enum class SinkKind { None, Csv, Binary };

void print_usage(const char* argv0) {
  std::cerr
      << "Usage: " << argv0
      << " --input <path> [--threads <N>] [--capacity <N>] [--chunk <N>]\n"
      << "                 [--backend lockfree|mutex] [--output <path>] [--sink csv|binary|auto]\n"
      << "                 [--verify]\n"
      << "\n"
      << "  Full ETL: mmap ingest -> queue -> SIMD-assisted parse/aggregate -> optional sink.\n"
      << "\n"
      << "  --input      Binary telemetry file (64B records)\n"
      << "  --threads    Worker threads (default: hardware concurrency, min 1)\n"
      << "  --capacity   Queue/ring capacity (default: 65536)\n"
      << "  --chunk      Records per slice (default: 256)\n"
      << "  --backend    lockfree (per-worker SPSC) | mutex (shared queue) [default: lockfree]\n"
      << "  --output     Optional aggregate sink path\n"
      << "  --sink       csv | binary | auto (from --output extension) [default: auto]\n"
      << "  --verify     Count checksum failures while scanning\n";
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

SinkKind detect_sink(std::string_view path, SinkKind requested) {
  if (requested != SinkKind::None && path.empty()) {
    throw std::runtime_error("--sink requires --output");
  }
  if (path.empty()) {
    return SinkKind::None;
  }
  if (requested == SinkKind::Csv || requested == SinkKind::Binary) {
    return requested;
  }
  // auto
  if (path.size() >= 4 && (path.ends_with(".csv") || path.ends_with(".CSV"))) {
    return SinkKind::Csv;
  }
  return SinkKind::Binary;
}

void consume_slice(const RecordSlice& slice, ddp::Aggregator& agg, bool verify,
                   std::uint64_t& checksum_failures) {
  const std::span<const ddp::TelemetryRecord> records{slice.ptr, slice.count};
  // Touch SIMD path for deserialization work / validation accounting, then aggregate.
  const ddp::ParseStats parsed = ddp::parse_records(records, verify);
  checksum_failures += parsed.checksum_failures;
  agg.add_span(records);
}

ddp::Aggregator run_lockfree(std::span<const ddp::TelemetryRecord> records, std::uint64_t threads,
                             std::uint64_t capacity, std::uint64_t chunk, bool verify,
                             std::uint64_t& checksum_failures) {
  const std::size_t nthreads = static_cast<std::size_t>(threads);
  std::vector<std::unique_ptr<ddp::SpscRingBuffer<RecordSlice>>> rings;
  rings.reserve(nthreads);
  for (std::size_t i = 0; i < nthreads; ++i) {
    rings.push_back(
        std::make_unique<ddp::SpscRingBuffer<RecordSlice>>(static_cast<std::size_t>(capacity)));
  }

  std::atomic<bool> producer_done{false};
  std::vector<ddp::Aggregator> locals(nthreads);
  std::vector<std::uint64_t> fail_counts(nthreads, 0);
  std::vector<std::thread> workers;
  workers.reserve(nthreads);

  for (std::size_t t = 0; t < nthreads; ++t) {
    workers.emplace_back([&, t] {
      RecordSlice slice;
      auto& ring = *rings[t];
      for (;;) {
        if (ring.try_pop(slice)) {
          consume_slice(slice, locals[t], verify, fail_counts[t]);
        } else if (producer_done.load(std::memory_order_acquire)) {
          while (ring.try_pop(slice)) {
            consume_slice(slice, locals[t], verify, fail_counts[t]);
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
  }

  std::size_t rr = 0;
  std::size_t offset = 0;
  while (offset < records.size()) {
    const std::size_t remaining = records.size() - offset;
    const std::size_t n =
        remaining < static_cast<std::size_t>(chunk) ? remaining : static_cast<std::size_t>(chunk);
    RecordSlice slice{records.data() + offset, static_cast<std::uint32_t>(n)};
    auto& ring = *rings[rr];
    while (!ring.try_push(slice)) {
#if defined(__x86_64__) || defined(_M_X64)
      __builtin_ia32_pause();
#else
      std::this_thread::yield();
#endif
    }
    rr = (rr + 1) % nthreads;
    offset += n;
  }

  producer_done.store(true, std::memory_order_release);
  for (auto& w : workers) {
    w.join();
  }

  ddp::Aggregator merged;
  checksum_failures = 0;
  for (std::size_t t = 0; t < nthreads; ++t) {
    merged.merge(locals[t]);
    checksum_failures += fail_counts[t];
  }
  return merged;
}

ddp::Aggregator run_mutex(std::span<const ddp::TelemetryRecord> records, std::uint64_t threads,
                          std::uint64_t capacity, std::uint64_t chunk, bool verify,
                          std::uint64_t& checksum_failures) {
  const std::size_t nthreads = static_cast<std::size_t>(threads);
  ddp::MutexQueue<RecordSlice> queue(static_cast<std::size_t>(capacity));
  std::vector<ddp::Aggregator> locals(nthreads);
  std::vector<std::uint64_t> fail_counts(nthreads, 0);
  std::vector<std::thread> workers;
  workers.reserve(nthreads);

  for (std::size_t t = 0; t < nthreads; ++t) {
    workers.emplace_back([&, t] {
      while (auto slice = queue.pop()) {
        consume_slice(*slice, locals[t], verify, fail_counts[t]);
      }
    });
  }

  std::size_t offset = 0;
  while (offset < records.size()) {
    const std::size_t remaining = records.size() - offset;
    const std::size_t n =
        remaining < static_cast<std::size_t>(chunk) ? remaining : static_cast<std::size_t>(chunk);
    RecordSlice slice{records.data() + offset, static_cast<std::uint32_t>(n)};
    if (!queue.push(slice)) {
      throw std::runtime_error("mutex queue closed unexpectedly during ingest");
    }
    offset += n;
  }
  queue.close();

  for (auto& w : workers) {
    w.join();
  }

  ddp::Aggregator merged;
  checksum_failures = 0;
  for (std::size_t t = 0; t < nthreads; ++t) {
    merged.merge(locals[t]);
    checksum_failures += fail_counts[t];
  }
  return merged;
}

}  // namespace

int main(int argc, char** argv) {
  std::string input;
  std::string output;
  std::uint64_t threads = std::max(1u, std::thread::hardware_concurrency());
  std::uint64_t capacity = 65536;
  std::uint64_t chunk = 256;
  Backend backend = Backend::Lockfree;
  SinkKind sink_req = SinkKind::None;  // None means auto when output set
  bool sink_explicit = false;
  bool verify = false;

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
    if (arg == "--input") {
      input = std::string(need_value("--input"));
    } else if (arg == "--output") {
      output = std::string(need_value("--output"));
    } else if (arg == "--threads") {
      if (!parse_u64(need_value("--threads"), threads) || threads == 0) {
        std::cerr << "invalid --threads\n";
        return 2;
      }
    } else if (arg == "--capacity") {
      if (!parse_u64(need_value("--capacity"), capacity) || capacity == 0) {
        std::cerr << "invalid --capacity\n";
        return 2;
      }
    } else if (arg == "--chunk") {
      if (!parse_u64(need_value("--chunk"), chunk) || chunk == 0) {
        std::cerr << "invalid --chunk\n";
        return 2;
      }
    } else if (arg == "--backend") {
      const auto v = need_value("--backend");
      if (v == "lockfree") {
        backend = Backend::Lockfree;
      } else if (v == "mutex") {
        backend = Backend::Mutex;
      } else {
        std::cerr << "invalid --backend (expected lockfree|mutex)\n";
        return 2;
      }
    } else if (arg == "--sink") {
      const auto v = need_value("--sink");
      sink_explicit = true;
      if (v == "csv") {
        sink_req = SinkKind::Csv;
      } else if (v == "binary") {
        sink_req = SinkKind::Binary;
      } else if (v == "auto") {
        sink_req = SinkKind::None;
      } else {
        std::cerr << "invalid --sink (expected csv|binary|auto)\n";
        return 2;
      }
    } else if (arg == "--verify") {
      verify = true;
    } else {
      std::cerr << "unknown argument: " << arg << "\n";
      print_usage(argv[0]);
      return 2;
    }
  }

  if (input.empty()) {
    print_usage(argv[0]);
    return 2;
  }

  try {
    const SinkKind sink = detect_sink(output, sink_explicit ? sink_req : SinkKind::None);

    ddp::MmapReader reader(input);
    const auto records = reader.records();
    if (records.empty()) {
      std::cerr << "input contains no records\n";
      return 1;
    }

    std::uint64_t checksum_failures = 0;
    const auto t0 = std::chrono::steady_clock::now();
    ddp::Aggregator agg =
        backend == Backend::Lockfree
            ? run_lockfree(records, threads, capacity, chunk, verify, checksum_failures)
            : run_mutex(records, threads, capacity, chunk, verify, checksum_failures);
    const auto t1 = std::chrono::steady_clock::now();

    if (sink == SinkKind::Csv) {
      agg.write_csv(output);
    } else if (sink == SinkKind::Binary) {
      agg.write_binary(output);
    }

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    const double rec_per_sec =
        sec > 0.0 ? static_cast<double>(agg.records()) / sec : 0.0;
    const auto metrics = agg.metrics();

    std::cout << "backend=" << (backend == Backend::Lockfree ? "lockfree" : "mutex") << "\n"
              << "avx2=" << (ddp::simd_avx2_enabled() ? "1" : "0") << "\n"
              << "input=" << input << "\n"
              << "threads=" << threads << "\n"
              << "capacity=" << capacity << "\n"
              << "chunk=" << chunk << "\n"
              << "mapped_bytes=" << reader.size() << "\n"
              << "records=" << agg.records() << "\n"
              << "metrics=" << metrics.size() << "\n"
              << "checksum_failures=" << checksum_failures << "\n"
              << "wall_sec=" << sec << "\n"
              << "throughput_rec_per_sec=" << rec_per_sec << "\n";
    if (!output.empty()) {
      std::cout << "output=" << output << "\n"
                << "sink=" << (sink == SinkKind::Csv ? "csv" : "binary") << "\n";
    }

    // Print a short head of aggregates for quick inspection.
    const std::size_t preview = std::min<std::size_t>(metrics.size(), 5);
    for (std::size_t i = 0; i < preview; ++i) {
      const auto& m = metrics[i];
      std::cout << "metric[" << m.metric_id << "] count=" << m.count << " sum=" << m.sum << "\n";
    }

    if (verify && checksum_failures != 0) {
      return 1;
    }
    return 0;
  } catch (const std::exception& ex) {
    std::cerr << "error: " << ex.what() << "\n";
    return 1;
  }
}
