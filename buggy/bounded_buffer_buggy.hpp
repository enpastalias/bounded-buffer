// bounded_buffer_buggy.hpp
//
// INTENTIONALLY BUGGY -- do not use. Kept alongside the correct
// version as a case study (see README.md, "Bug Case Study" section).
//
// The bug: size() is read OUTSIDE the lock to decide whether to wait,
// and the actual push/pop happens in a SEPARATE locked section. This
// looks "optimized" (check-then-lock instead of holding the lock
// across both check and mutation) but it reintroduces a classic
// check-then-act race: two producers can both see size() < capacity,
// both proceed to lock and push, and overrun the capacity invariant.
// Under heavier contention it also produces a genuine TSan-reported
// data race on the unguarded size() read happening concurrently with
// queue_.push()/pop() under the lock.

#pragma once

#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <queue>
#include <stdexcept>
#include <thread>

template <typename T>
class BuggyBoundedBuffer {
public:
    explicit BuggyBoundedBuffer(std::size_t capacity) : capacity_(capacity) {
        if (capacity_ == 0) {
            throw std::invalid_argument("capacity must be > 0");
        }
    }

    bool push(T item) {
        // BUG: reading queue_.size() here with no lock held at all.
        // This races with queue_.push()/queue_.pop() in other threads
        // running under mutex_ -- a classic unsynchronized read/write
        // data race, and also a stale check-then-act race even if it
        // were synchronized as a separate critical section.
        while (queue_.size() >= capacity_ && !closed_) {
            std::this_thread::yield();
        }

        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_) return false;
        queue_.push(std::move(item));
        not_empty_.notify_one();
        return true;
    }

    bool pop(T& out) {
        std::unique_lock<std::mutex> lock(mutex_);
        not_empty_.wait(lock, [this] { return !queue_.empty() || closed_; });
        if (queue_.empty()) return false;
        out = std::move(queue_.front());
        queue_.pop();
        return true;
    }

    void close() {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
        not_empty_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable not_empty_;
    std::queue<T> queue_;
    const std::size_t capacity_;
    bool closed_ = false;
};
