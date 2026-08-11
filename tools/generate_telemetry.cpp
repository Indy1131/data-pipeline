#include "ddp/telemetry_record.hpp"

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <random>
#include <string>
#include <string_view>
#include <vector>

namespace {

void print_usage(const char* argv0) {
  std::cerr << "Usage: " << argv0
            << " --output <path> --count <N> [--seed <u64>] [--batch <N>]\n"
            << "\n"
            << "  --output   Output binary file path\n"
            << "  --count    Number of TelemetryRecord values to write\n"
            << "  --seed     PRNG seed (default: 42)\n"
            << "  --batch    Records buffered per fwrite (default: 65536)\n";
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
  std::string output;
  std::uint64_t count = 0;
  std::uint64_t seed = 42;
  std::uint64_t batch = 65536;
  bool have_count = false;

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
    if (arg == "--output") {
      output = std::string(need_value("--output"));
    } else if (arg == "--count") {
      if (!parse_u64(need_value("--count"), count)) {
        std::cerr << "invalid --count\n";
        return 2;
      }
      have_count = true;
    } else if (arg == "--seed") {
      if (!parse_u64(need_value("--seed"), seed)) {
        std::cerr << "invalid --seed\n";
        return 2;
      }
    } else if (arg == "--batch") {
      if (!parse_u64(need_value("--batch"), batch) || batch == 0) {
        std::cerr << "invalid --batch\n";
        return 2;
      }
    } else {
      std::cerr << "unknown argument: " << arg << "\n";
      print_usage(argv[0]);
      return 2;
    }
  }

  if (output.empty() || !have_count) {
    print_usage(argv[0]);
    return 2;
  }

  std::ofstream out(output, std::ios::binary | std::ios::trunc);
  if (!out) {
    std::cerr << "failed to open output: " << output << "\n";
    return 1;
  }

  std::mt19937_64 rng(seed);
  std::uniform_int_distribution<std::uint32_t> device_dist(1, 10'000);
  std::uniform_int_distribution<std::uint32_t> metric_dist(1, 256);
  std::uniform_real_distribution<float> value_dist(-1000.0f, 1000.0f);

  std::vector<ddp::TelemetryRecord> buffer(static_cast<std::size_t>(batch));
  const std::uint64_t base_ts = 1'700'000'000'000'000'000ULL;  // fixed synthetic epoch

  std::uint64_t written = 0;
  while (written < count) {
    const std::uint64_t remaining = count - written;
    const std::size_t n = static_cast<std::size_t>(remaining < batch ? remaining : batch);

    for (std::size_t i = 0; i < n; ++i) {
      ddp::TelemetryRecord& rec = buffer[i];
      rec.timestamp_ns = base_ts + (written + i) * 1000ULL;
      rec.device_id = device_dist(rng);
      rec.metric_id = metric_dist(rng);
      for (float& v : rec.values) {
        v = value_dist(rng);
      }
      rec.flags = 0;
      ddp::finalize_record(rec);
    }

    out.write(reinterpret_cast<const char*>(buffer.data()),
              static_cast<std::streamsize>(n * sizeof(ddp::TelemetryRecord)));
    if (!out) {
      std::cerr << "write failed after " << written << " records\n";
      return 1;
    }
    written += n;
  }

  out.flush();
  if (!out) {
    std::cerr << "flush failed\n";
    return 1;
  }

  const std::uint64_t bytes = written * sizeof(ddp::TelemetryRecord);
  std::cout << "wrote " << written << " records (" << bytes << " bytes) to " << output
            << "\n";
  return 0;
}
