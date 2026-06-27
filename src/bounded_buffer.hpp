// bounded_buffer.hpp
//
// A fixed-capacity, thread-safe circular buffer supporting multiple
// producers and multiple consumers.
//
// Design:
//   - One mutex guards the buffer + counts (simple, correct; a
//     lock-free or two-lock version would be a natural follow-up).
//   - Two condition variables avoid the thundering-herd problem you'd
//     get from a single CV: producers only wait on `not_full_`,
//     consumers only wait on `not_empty_`.
//   - `close()` implements a "poison pill" style shutdown: once closed
//     and drained, consumers stop blocking and pop() returns false.

#pragma once

#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <queue>
#include <stdexcept>

template <typename T>
class BoundedBuffer {
public:
    explicit BoundedBuffer(std::size_t capacity) : capacity_(capacity) {
        if (capacity_ == 0) {
            throw std::invalid_argument("BoundedBuffer capacity must be > 0");
        }
    }

    // Blocks if the buffer is full. Returns false if the buffer is
    // closed (producer should stop).
    bool push(T item) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_full_.wait(lock, [this] {
            return queue_.size() < capacity_ || closed_;
        });

        if (closed_) {
            return false;
        }

        queue_.push(std::move(item));
        lock.unlock();
        not_empty_.notify_one();
        return true;
    }

    // Blocks if the buffer is empty. Returns false (and sets nothing
    // into `out`) once the buffer is closed AND drained -- that's how
    // consumers know to exit.
    bool pop(T& out) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_empty_.wait(lock, [this] {
            return !queue_.empty() || closed_;
        });

        if (queue_.empty()) {
            // closed_ must be true to reach here; nothing left to drain.
            return false;
        }

        out = std::move(queue_.front());
        queue_.pop();
        lock.unlock();
        not_full_.notify_one();
        return true;
    }

    // Signals shutdown. Wakes every waiter. Producers stop accepting
    // new pushes; consumers keep draining whatever is left, then exit.
    void close() {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    std::size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return queue_.size();
    }

    std::size_t capacity() const { return capacity_; }

private:
    mutable std::mutex mutex_;
    std::condition_variable not_full_;
    std::condition_variable not_empty_;
    std::queue<T> queue_;
    const std::size_t capacity_;
    bool closed_ = false;
};
