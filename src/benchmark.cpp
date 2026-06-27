// benchmark.cpp
//
// Measures throughput (items/sec) of BoundedBuffer across a sweep of
// thread counts and buffer capacities. Not a microbenchmark framework
// -- just enough signal to reason about where contention costs you.

#include "bounded_buffer.hpp"

#include <atomic>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <thread>
#include <vector>

struct WorkItem {
    int producer_id;
    int seq;
};

double run_once(int num_producers, int num_consumers,
                 int items_per_producer, std::size_t capacity) {
    BoundedBuffer<WorkItem> buffer(capacity);
    std::atomic<long> total_consumed{0};

    std::vector<std::thread> producers, consumers;

    auto start = std::chrono::steady_clock::now();

    for (int p = 0; p < num_producers; ++p) {
        producers.emplace_back([&buffer, p, items_per_producer] {
            for (int i = 0; i < items_per_producer; ++i) {
                buffer.push(WorkItem{p, i});
            }
        });
    }
    for (int c = 0; c < num_consumers; ++c) {
        consumers.emplace_back([&buffer, &total_consumed] {
            WorkItem item;
            while (buffer.pop(item)) {
                total_consumed.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    for (auto& t : producers) t.join();
    buffer.close();
    for (auto& t : consumers) t.join();

    auto end = std::chrono::steady_clock::now();
    double seconds = std::chrono::duration<double>(end - start).count();
    long total_items = static_cast<long>(num_producers) * items_per_producer;
    return total_items / seconds;
}

int main() {
    const int items_per_producer = 200000;

    std::vector<std::pair<int, int>> thread_configs = {
        {1, 1}, {2, 2}, {4, 4}, {8, 8}, {16, 16}
    };
    std::vector<std::size_t> capacities = {8, 64, 1024};

    std::cout << std::left
              << std::setw(12) << "producers"
              << std::setw(12) << "consumers"
              << std::setw(12) << "capacity"
              << std::setw(18) << "throughput/s"
              << "\n";
    std::cout << std::string(54, '-') << "\n";

    for (auto cap : capacities) {
        for (auto [p, c] : thread_configs) {
            double throughput = run_once(p, c, items_per_producer, cap);
            std::cout << std::left
                      << std::setw(12) << p
                      << std::setw(12) << c
                      << std::setw(12) << cap
                      << std::setw(18) << std::fixed << std::setprecision(0) << throughput
                      << "\n";
        }
        std::cout << "\n";
    }

    return 0;
}
