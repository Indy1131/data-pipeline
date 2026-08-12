#include "ddp/lockfree_ring_buffer.hpp"
#include "ddp/mmap_reader.hpp"
#include "ddp/simd_parser.hpp"
#include "ddp/telemetry_record.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <span>
#include <string>
#include <string_view>
#include <thread>

namespace {

struct RecordSlice {
  const ddp::TelemetryRecord* ptr = nullptr;
  std::uint32_t count = 0;
};

void print_usage(const char* argv0) {
  std::cerr << "Usage: " << argv0
            << " --input <path> [--mode parse|pipeline] [--verify] [--capacity <N>] "
               "[--chunk <N>] [--repeats <N>]\n"
            << "\n"
            << "  End-to-end throughput: mmap ingest -> (optional ring) -> SIMD parse.\n"
            << "  Pipeline mode pushes zero-copy pointers/slices into an SPSC ring.\n"
            << "\n"
            << "  --input     Binary telemetry file (64B records)\n"
            << "  --mode      parse (direct) | pipeline (SPSC slices) [default: pipeline]\n"
            << "  --verify    Validate record checksums during parse\n"
            << "  --capacity  Ring capacity for pipeline mode (default: 65536)\n"
            << "  --chunk     Records per ring slice in pipeline mode (default: 256)\n"
            << "  --repeats   Passes over the mapped data (default: 1)\n";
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

void merge_stats(ddp::ParseStats& dst, const ddp::ParseStats& src) {
  dst.records += src.records;
  dst.checksum_failures += src.checksum_failures;
  dst.device_id_sum += src.device_id_sum;
  dst.metric_id_xor ^= src.metric_id_xor;
  dst.value_sum += src.value_sum;
}

ddp::ParseStats run_parse_direct(std::span<const ddp::TelemetryRecord> records, bool verify,
                                 std::uint64_t repeats) {
  ddp::ParseStats total;
  for (std::uint64_t r = 0; r < repeats; ++r) {
    merge_stats(total, ddp::parse_records(records, verify));
  }
  return total;
}

ddp::ParseStats run_parse_pipeline(std::span<const ddp::TelemetryRecord> records, bool verify,
                                   std::uint64_t capacity, std::uint64_t chunk,
                                   std::uint64_t repeats) {
  ddp::SpscRingBuffer<RecordSlice> ring(static_cast<std::size_t>(capacity));
  std::atomic<bool> producer_done{false};
  ddp::ParseStats total;

  std::thread consumer([&] {
    ddp::ParseStats local;
    RecordSlice slice;
    for (;;) {
      if (ring.try_pop(slice)) {
        merge_stats(local,
                    ddp::parse_records(std::span<const ddp::TelemetryRecord>{slice.ptr, slice.count},
                                       verify));
      } else if (producer_done.load(std::memory_order_acquire)) {
        while (ring.try_pop(slice)) {
          merge_stats(
              local, ddp::parse_records(
                         std::span<const ddp::TelemetryRecord>{slice.ptr, slice.count}, verify));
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
    total = local;
  });

  for (std::uint64_t r = 0; r < repeats; ++r) {
    std::size_t offset = 0;
    while (offset < records.size()) {
      const std::size_t remaining = records.size() - offset;
      const std::size_t n =
          remaining < static_cast<std::size_t>(chunk) ? remaining : static_cast<std::size_t>(chunk);
      RecordSlice slice{records.data() + offset, static_cast<std::uint32_t>(n)};
      while (!ring.try_push(slice)) {
#if defined(__x86_64__) || defined(_M_X64)
        __builtin_ia32_pause();
#else
        std::this_thread::yield();
#endif
      }
      offset += n;
    }
  }

  producer_done.store(true, std::memory_order_release);
  consumer.join();
  return total;
}

}  // namespace

int main(int argc, char** argv) {
  std::string input;
  std::string mode = "pipeline";
  bool verify = false;
  std::uint64_t capacity = 65536;
  std::uint64_t chunk = 256;
  std::uint64_t repeats = 1;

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
    } else if (arg == "--mode") {
      mode = std::string(need_value("--mode"));
      if (mode != "parse" && mode != "pipeline") {
        std::cerr << "invalid --mode (expected parse|pipeline)\n";
        return 2;
      }
    } else if (arg == "--verify") {
      verify = true;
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
    } else if (arg == "--repeats") {
      if (!parse_u64(need_value("--repeats"), repeats) || repeats == 0) {
        std::cerr << "invalid --repeats\n";
        return 2;
      }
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
    ddp::MmapReader reader(input);
    const auto records = reader.records();
    if (records.empty()) {
      std::cerr << "input contains no records\n";
      return 1;
    }

    const auto t0 = std::chrono::steady_clock::now();
    ddp::ParseStats stats;
    if (mode == "parse") {
      stats = run_parse_direct(records, verify, repeats);
    } else {
      stats = run_parse_pipeline(records, verify, capacity, chunk, repeats);
    }
    const auto t1 = std::chrono::steady_clock::now();

    const double sec = std::chrono::duration<double>(t1 - t0).count();
    const double rec_per_sec = sec > 0.0 ? static_cast<double>(stats.records) / sec : 0.0;

    std::cout << "mode=" << mode << "\n"
              << "avx2=" << (ddp::simd_avx2_enabled() ? "1" : "0") << "\n"
              << "input=" << input << "\n"
              << "mapped_bytes=" << reader.size() << "\n"
              << "file_records=" << records.size() << "\n"
              << "repeats=" << repeats << "\n"
              << "verify=" << (verify ? 1 : 0) << "\n"
              << "parsed_records=" << stats.records << "\n"
              << "checksum_failures=" << stats.checksum_failures << "\n"
              << "device_id_sum=" << stats.device_id_sum << "\n"
              << "metric_id_xor=" << stats.metric_id_xor << "\n"
              << "value_sum=" << stats.value_sum << "\n"
              << "wall_sec=" << sec << "\n"
              << "throughput_rec_per_sec=" << rec_per_sec << "\n";

    if (verify && stats.checksum_failures != 0) {
      return 1;
    }
    return 0;
  } catch (const std::exception& ex) {
    std::cerr << "error: " << ex.what() << "\n";
    return 1;
  }
}
