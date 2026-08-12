#pragma once

#include <algorithm>
#include <cstdint>
#include <fstream>
#include <limits>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "ddp/telemetry_record.hpp"

namespace ddp {

struct MetricAggregate {
  std::uint32_t metric_id = 0;
  std::uint64_t count = 0;
  double sum = 0.0;
  double min_value = std::numeric_limits<double>::infinity();
  double max_value = -std::numeric_limits<double>::infinity();
};

// Per-metric sums/counts over telemetry values (sum of the four floats per record).
class Aggregator {
 public:
  void add(const TelemetryRecord& rec) {
    const double total = static_cast<double>(rec.values[0]) + static_cast<double>(rec.values[1]) +
                         static_cast<double>(rec.values[2]) + static_cast<double>(rec.values[3]);
    ensure_slot(rec.metric_id);
    MetricAggregate& slot = slots_[rec.metric_id];
    slot.metric_id = rec.metric_id;
    ++slot.count;
    slot.sum += total;
    slot.min_value = std::min(slot.min_value, total);
    slot.max_value = std::max(slot.max_value, total);
    ++records_;
  }

  void add_span(std::span<const TelemetryRecord> records) {
    for (const TelemetryRecord& rec : records) {
      add(rec);
    }
  }

  void merge(const Aggregator& other) {
    if (other.slots_.size() > slots_.size()) {
      slots_.resize(other.slots_.size());
    }
    for (std::size_t i = 0; i < other.slots_.size(); ++i) {
      const MetricAggregate& src = other.slots_[i];
      if (src.count == 0) {
        continue;
      }
      MetricAggregate& dst = slots_[i];
      if (dst.count == 0) {
        dst = src;
      } else {
        dst.count += src.count;
        dst.sum += src.sum;
        dst.min_value = std::min(dst.min_value, src.min_value);
        dst.max_value = std::max(dst.max_value, src.max_value);
      }
    }
    records_ += other.records_;
  }

  [[nodiscard]] std::uint64_t records() const noexcept { return records_; }

  [[nodiscard]] std::vector<MetricAggregate> metrics() const {
    std::vector<MetricAggregate> out;
    out.reserve(slots_.size());
    for (const MetricAggregate& slot : slots_) {
      if (slot.count > 0) {
        out.push_back(slot);
      }
    }
    std::sort(out.begin(), out.end(),
              [](const MetricAggregate& a, const MetricAggregate& b) {
                return a.metric_id < b.metric_id;
              });
    return out;
  }

  void write_csv(std::string_view path) const {
    std::ofstream out{std::string(path), std::ios::trunc};
    if (!out) {
      throw std::runtime_error("failed to open CSV sink: " + std::string(path));
    }
    out << "metric_id,count,sum,min,max\n";
    out.setf(std::ios::fixed);
    out.precision(6);
    for (const MetricAggregate& m : metrics()) {
      out << m.metric_id << ',' << m.count << ',' << m.sum << ',' << m.min_value << ','
          << m.max_value << '\n';
    }
    if (!out) {
      throw std::runtime_error("failed while writing CSV sink: " + std::string(path));
    }
  }

  // Binary sink: repeated [metric_id u32][count u64][sum f64][min f64][max f64]
  void write_binary(std::string_view path) const {
    std::ofstream out{std::string(path), std::ios::binary | std::ios::trunc};
    if (!out) {
      throw std::runtime_error("failed to open binary sink: " + std::string(path));
    }
    for (const MetricAggregate& m : metrics()) {
      out.write(reinterpret_cast<const char*>(&m.metric_id), sizeof(m.metric_id));
      out.write(reinterpret_cast<const char*>(&m.count), sizeof(m.count));
      out.write(reinterpret_cast<const char*>(&m.sum), sizeof(m.sum));
      out.write(reinterpret_cast<const char*>(&m.min_value), sizeof(m.min_value));
      out.write(reinterpret_cast<const char*>(&m.max_value), sizeof(m.max_value));
    }
    if (!out) {
      throw std::runtime_error("failed while writing binary sink: " + std::string(path));
    }
  }

 private:
  void ensure_slot(std::uint32_t metric_id) {
    const std::size_t need = static_cast<std::size_t>(metric_id) + 1;
    if (slots_.size() < need) {
      slots_.resize(need);
    }
  }

  std::vector<MetricAggregate> slots_;
  std::uint64_t records_ = 0;
};

}  // namespace ddp
