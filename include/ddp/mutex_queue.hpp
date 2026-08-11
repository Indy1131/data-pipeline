#pragma once

#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace ddp {

// Bounded multi-producer / multi-consumer queue protected by a mutex.
// Used as the latency baseline against the lock-free ring buffer.
template <typename T>
class MutexQueue {
 public:
  explicit MutexQueue(std::size_t capacity)
      : capacity_(capacity), buffer_(capacity) {
    if (capacity_ == 0) {
      throw std::invalid_argument("MutexQueue capacity must be > 0");
    }
  }

  MutexQueue(const MutexQueue&) = delete;
  MutexQueue& operator=(const MutexQueue&) = delete;

  // Blocks until space is available or the queue is closed.
  // Returns false if closed before the item can be enqueued.
  bool push(T value) {
    std::unique_lock lock(mutex_);
    not_full_.wait(lock, [&] { return size_ < capacity_ || closed_; });
    if (closed_) {
      return false;
    }

    buffer_[tail_] = std::move(value);
    tail_ = (tail_ + 1) % capacity_;
    ++size_;
    lock.unlock();
    not_empty_.notify_one();
    return true;
  }

  // Non-blocking push. Returns false if full or closed.
  bool try_push(T value) {
    std::unique_lock lock(mutex_);
    if (closed_ || size_ == capacity_) {
      return false;
    }

    buffer_[tail_] = std::move(value);
    tail_ = (tail_ + 1) % capacity_;
    ++size_;
    lock.unlock();
    not_empty_.notify_one();
    return true;
  }

  // Blocks until an item is available or the queue is closed and drained.
  // Returns nullopt when closed and empty.
  std::optional<T> pop() {
    std::unique_lock lock(mutex_);
    not_empty_.wait(lock, [&] { return size_ > 0 || closed_; });
    if (size_ == 0) {
      return std::nullopt;
    }

    T value = std::move(buffer_[head_]);
    head_ = (head_ + 1) % capacity_;
    --size_;
    lock.unlock();
    not_full_.notify_one();
    return value;
  }

  // Non-blocking pop. Returns nullopt if empty.
  std::optional<T> try_pop() {
    std::unique_lock lock(mutex_);
    if (size_ == 0) {
      return std::nullopt;
    }

    T value = std::move(buffer_[head_]);
    head_ = (head_ + 1) % capacity_;
    --size_;
    lock.unlock();
    not_full_.notify_one();
    return value;
  }

  // Wakes all waiters. Further pushes fail; pops drain remaining items.
  void close() {
    {
      std::lock_guard lock(mutex_);
      closed_ = true;
    }
    not_empty_.notify_all();
    not_full_.notify_all();
  }

  [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }

  [[nodiscard]] std::size_t size() const {
    std::lock_guard lock(mutex_);
    return size_;
  }

  [[nodiscard]] bool closed() const {
    std::lock_guard lock(mutex_);
    return closed_;
  }

 private:
  const std::size_t capacity_;
  std::vector<T> buffer_;
  std::size_t head_ = 0;
  std::size_t tail_ = 0;
  std::size_t size_ = 0;
  bool closed_ = false;

  mutable std::mutex mutex_;
  std::condition_variable not_empty_;
  std::condition_variable not_full_;
};

}  // namespace ddp
