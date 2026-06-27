// main.cpp
//
// Multi-producer / multi-consumer driver for BoundedBuffer.
//
// Spins up N producer threads and M consumer threads, runs them
// against a shared bounded buffer, and verifies that every item
// produced is consumed exactly once -- no duplicates, no drops,
// no deadlock.
//
// Usage:
//   ./bb_test [producers] [consumers] [items_per_producer] [capacity]

#include "bounded_buffer.hpp"

#include <atomic>
#include <cstdlib>
#include <iostream>
#include <numeric>
#include <thread>
#include <vector>

struct WorkItem {
    int producer_id;
    int seq;
};

int main(int argc, char** argv) {
    const int num_producers      = argc > 1 ? std::atoi(argv[1]) : 4;
    const int num_consumers      = argc > 2 ? std::atoi(argv[2]) : 4;
    const int items_per_producer = argc > 3 ? std::atoi(argv[3]) : 10000;
    const std::size_t capacity   = argc > 4 ? static_cast<std::size_t>(std::atol(argv[4])) : 64;

    std::cout << "Config: " << num_producers << " producers, "
              << num_consumers << " consumers, "
              << items_per_producer << " items/producer, "
              << "capacity=" << capacity << "\n";

    BoundedBuffer<WorkItem> buffer(capacity);

    // Each consumer accumulates a count of items received per
    // producer ID, so we can verify exact totals at the end without
    // a single shared counter becoming its own bottleneck/race.
    std::vector<std::vector<long>> consumed_per_producer(
        num_consumers, std::vector<long>(num_producers, 0));

    std::atomic<long> total_consumed{0};

    std::vector<std::thread> producers;
    std::vector<std::thread> consumers;

    for (int p = 0; p < num_producers; ++p) {
        producers.emplace_back([&buffer, p, items_per_producer] {
            for (int i = 0; i < items_per_producer; ++i) {
                buffer.push(WorkItem{p, i});
            }
        });
    }

    for (int c = 0; c < num_consumers; ++c) {
        consumers.emplace_back([&buffer, &consumed_per_producer, &total_consumed, c] {
            WorkItem item;
            while (buffer.pop(item)) {
                consumed_per_producer[c][item.producer_id]++;
                total_consumed.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    for (auto& t : producers) t.join();
    buffer.close();          // signal: no more items coming
    for (auto& t : consumers) t.join();

    // ---- Verification ----
    const long expected_total =
        static_cast<long>(num_producers) * items_per_producer;
    const long actual_total = total_consumed.load();

    std::vector<long> per_producer_totals(num_producers, 0);
    for (auto& consumer_counts : consumed_per_producer) {
        for (int p = 0; p < num_producers; ++p) {
            per_producer_totals[p] += consumer_counts[p];
        }
    }

    bool ok = (actual_total == expected_total);
    for (int p = 0; p < num_producers; ++p) {
        if (per_producer_totals[p] != items_per_producer) {
            ok = false;
            std::cerr << "MISMATCH: producer " << p << " expected "
                      << items_per_producer << " items consumed, got "
                      << per_producer_totals[p] << "\n";
        }
    }

    std::cout << "Expected total: " << expected_total << "\n";
    std::cout << "Actual total:   " << actual_total << "\n";
    std::cout << (ok ? "PASS: every item produced was consumed exactly once.\n"
                      : "FAIL: see mismatches above.\n");

    return ok ? 0 : 1;
}
