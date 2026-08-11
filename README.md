# Distributed Data Processing Pipeline (DDP)

C++20 telemetry ETL skeleton: fixed-width records, `mmap` zero-copy input, mutex-queue latency baseline, and (upcoming) lock-free ingest + AVX2 deserialization.

## Build

```bash
cmake -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=g++
cmake --build build -j
```

AVX2 is on by default (`-mavx2`). Disable with `-DDDP_ENABLE_AVX2=OFF`. Prefer `g++` if `clang++` cannot find `libstdc++`.

## Generate synthetic telemetry

```bash
./build/generate_telemetry --output data/telemetry.bin --count 1000000
```

Each record is a packed 64-byte `TelemetryRecord` (timestamp, device, metric, four floats, checksum).

## Verify mmap ingest

```bash
mkdir -p data
./build/generate_telemetry --output data/telemetry.bin --count 100000
./build/verify_mmap data/telemetry.bin
```

`MmapReader` maps the file read-only and exposes a `std::span<const TelemetryRecord>` over the mapped bytes (no per-record copy).

## Mutex queue latency baseline

```bash
./build/latency_bench --ops 200000 --capacity 1024 --warmup 20000
```

Reports enqueue→dequeue handoff latency (p50/p99/mean) for the mutex + condition_variable queue. This is the baseline later compared against the lock-free ring buffer.

## Layout

| Path | Role |
|------|------|
| `include/ddp/telemetry_record.hpp` | 64-byte record schema |
| `include/ddp/mmap_reader.hpp` | mmap reader API |
| `include/ddp/mutex_queue.hpp` | mutex-backed bounded queue |
| `src/mmap_reader.cpp` | POSIX mmap implementation |
| `tools/generate_telemetry.cpp` | synthetic data writer |
| `tools/verify_mmap.cpp` | smoke check for mapped records |
| `bench/latency_bench.cpp` | mutex queue latency harness |
