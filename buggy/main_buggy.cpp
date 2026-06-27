// main_buggy.cpp
//
// Same driver logic as src/main.cpp, but against BuggyBoundedBuffer,
// to demonstrate the data race under ThreadSanitizer.

#include "bounded_buffer_buggy.hpp"

#include <atomic>
#include <cstdlib>
#include <iostream>
#include <thread>
#include <vector>

struct WorkItem {
    int producer_id;
    int seq;
};

int main(int argc, char** argv) {
    const int num_producers      = argc > 1 ? std::atoi(argv[1]) : 4;
    const int num_consumers      = argc > 2 ? std::atoi(argv[2]) : 4;
    const int items_per_producer = argc > 3 ? std::atoi(argv[3]) : 5000;
    const std::size_t capacity   = argc > 4 ? static_cast<std::size_t>(std::atol(argv[4])) : 32;

    std::cout << "[BUGGY] " << num_producers << " producers, "
              << num_consumers << " consumers, "
              << items_per_producer << " items/producer, "
              << "capacity=" << capacity << "\n";

    BuggyBoundedBuffer<WorkItem> buffer(capacity);
    std::atomic<long> total_consumed{0};

    std::vector<std::thread> producers, consumers;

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

    long expected = static_cast<long>(num_producers) * items_per_producer;
    std::cout << "Expected: " << expected << "  Actual: " << total_consumed.load() << "\n";
    return 0;
}
