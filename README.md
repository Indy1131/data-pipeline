# Distributed Data Processing Pipeline (DDP)

C++20 telemetry ETL: fixed-width records, `mmap` zero-copy input, lock-free SPSC ring buffer, AVX2 deserialization, and latency/throughput benches.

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

## Latency: mutex vs lock-free ring

```bash
./build/ring_buffer_smoke
./build/latency_bench --backend compare --ops 200000 --capacity 1024 --warmup 20000
```

`latency_bench` measures enqueue→dequeue handoff latency for both backends and prints p50/p99 reduction of the lock-free path vs the mutex queue. Use `--backend mutex` or `--backend lockfree` to run one side alone.

The SPSC ring uses power-of-two capacity with cache-line-padded indexes and acquire/release atomics.

## Throughput: AVX2 zero-copy parse

```bash
mkdir -p data
./build/generate_telemetry --output data/telemetry.bin --count 5000000
./build/throughput_bench --input data/telemetry.bin --mode parse --repeats 4
./build/throughput_bench --input data/telemetry.bin --mode pipeline --repeats 2
```

`parse` walks the mmap span with AVX2 loads (no per-record memcpy). `pipeline` pushes zero-copy record slices through the SPSC ring to a consumer that SIMD-parses them. Target: **≥10M records/sec** in Release with AVX2.

## Layout

| Path | Role |
|------|------|
| `include/ddp/telemetry_record.hpp` | 64-byte record schema |
| `include/ddp/mmap_reader.hpp` | mmap reader API |
| `include/ddp/mutex_queue.hpp` | mutex-backed bounded queue |
| `include/ddp/lockfree_ring_buffer.hpp` | SPSC lock-free ring buffer |
| `include/ddp/simd_parser.hpp` | AVX2/scalar parse API |
| `src/mmap_reader.cpp` | POSIX mmap implementation |
| `src/simd_parser.cpp` | AVX2 zero-copy deserializer |
| `tools/generate_telemetry.cpp` | synthetic data writer |
| `tools/verify_mmap.cpp` | smoke check for mapped records |
| `tools/ring_buffer_smoke.cpp` | SPSC push/pop integrity check |
| `bench/latency_bench.cpp` | mutex vs lock-free latency harness |
| `bench/throughput_bench.cpp` | mmap → ring → SIMD throughput harness |
