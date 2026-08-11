#include "ddp/mmap_reader.hpp"
#include "ddp/telemetry_record.hpp"

#include <cstdint>
#include <iostream>
#include <string>

// Small smoke tool for commit 1: mmap a generated file and validate records.
int main(int argc, char** argv) {
  if (argc != 2) {
    std::cerr << "Usage: " << argv[0] << " <telemetry.bin>\n";
    return 2;
  }

  const std::string path = argv[1];
  try {
    ddp::MmapReader reader(path);
    const auto records = reader.records();

    std::uint64_t bad = 0;
    for (const ddp::TelemetryRecord& rec : records) {
      if (!ddp::verify_record(rec)) {
        ++bad;
      }
    }

    std::cout << "path=" << reader.path() << "\n"
              << "bytes=" << reader.size() << "\n"
              << "records=" << records.size() << "\n"
              << "bad_checksums=" << bad << "\n";

    return bad == 0 ? 0 : 1;
  } catch (const std::exception& ex) {
    std::cerr << "error: " << ex.what() << "\n";
    return 1;
  }
}
