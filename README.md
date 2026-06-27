# Bounded Buffer (Producer–Consumer Queue)

A thread-safe, fixed-capacity circular buffer in C++17 supporting
multiple producers and multiple consumers, built to be correct under
heavy concurrent load and verified with AddressSanitizer,
UndefinedBehaviorSanitizer, and ThreadSanitizer.

## Why this exists

This is a deliberately small, focused systems project: get the
concurrency primitives right (mutex + condition variables, blocking
semantics, graceful shutdown), prove correctness under sanitizers
rather than just "it ran fine a few times," and measure how it
actually performs under contention.

## Design

- **One mutex** guards the queue and its size. Two condition
  variables (`not_full_`, `not_empty_`) avoid waking every waiter on
  every signal — producers only wake on space becoming available,
  consumers only wake on data becoming available.
- **Blocking `push`/`pop`**: a full buffer blocks producers; an empty
  buffer blocks consumers. No busy-waiting in the correct version.
- **Graceful shutdown via `close()`**: a "poison pill" style signal.
  Once closed, producers stop being accepted, but consumers keep
  draining whatever is already queued before `pop()` returns `false`
  to signal "no more work, ever."

See [`src/bounded_buffer.hpp`](src/bounded_buffer.hpp).

## Building and running

```bash
# Correctness test (multi-producer / multi-consumer, verifies exact counts)
g++ -std=c++17 -O2 -pthread -Wall -Wextra -o bb_test src/main.cpp
./bb_test [producers] [consumers] [items_per_producer] [capacity]
# defaults: 4 4 10000 64

# Under AddressSanitizer + UndefinedBehaviorSanitizer
g++ -std=c++17 -O1 -g -pthread -fsanitize=address,undefined -o bb_test_asan src/main.cpp
./bb_test_asan 4 4 5000 32

# Under ThreadSanitizer
g++ -std=c++17 -O1 -g -pthread -fsanitize=thread -o bb_test_tsan src/main.cpp
./bb_test_tsan 8 8 20000 16

# Benchmark sweep across thread counts / capacities
g++ -std=c++17 -O2 -pthread -o benchmark src/benchmark.cpp
./benchmark
```

All three sanitizer configurations run clean against the correct
implementation, including at high contention (8 producers, 8
consumers, capacity 16).

## Bug case study: a data race I introduced, caught with TSan

To make sure I actually understood the failure modes here — not just
the textbook solution — I wrote a second, intentionally flawed
version (`buggy/bounded_buffer_buggy.hpp`) and ran it under
ThreadSanitizer.

**The bug:** in `push()`, the buggy version checks `queue_.size() >=
capacity_` in a spin-wait loop *without holding the lock*, then
acquires the lock separately to actually push:

```cpp
// BUG: unsynchronized read of queue_.size(), racing with
// queue_.push()/queue_.pop() under the lock elsewhere.
while (queue_.size() >= capacity_ && !closed_) {
    std::this_thread::yield();
}
std::lock_guard<std::mutex> lock(mutex_);
...
queue_.push(std::move(item));
```

This looks like a harmless "fast path" check before paying for the
lock, but it's wrong in two ways:

1. **Unsynchronized memory access**: `size()` is read with no lock
   held while other threads mutate the same `std::deque` under the
   lock. That's a genuine data race on the object's internal state,
   not just a logical race — undefined behavior per the C++ memory
   model, independent of whether it happens to "work."
2. **Check-then-act race**: even if the read were synchronized, two
   producers could both observe `size() < capacity_`, both proceed,
   and both push — overrunning the capacity invariant the buffer is
   supposed to guarantee.

**Reproducing it:**

```bash
g++ -std=c++17 -O1 -g -pthread -fsanitize=thread \
    -o bb_buggy_tsan buggy/main_buggy.cpp
./bb_buggy_tsan 8 8 20000 16
```

TSan reports it immediately and consistently:

```
WARNING: ThreadSanitizer: data race
  Read of size 8 at 0x7fff... by thread T2:
    #0 std::deque<...>::size() const
    #1 BuggyBoundedBuffer<WorkItem>::push(WorkItem)
        buggy/bounded_buffer_buggy.hpp:40

  Previous write of size 8 at 0x7fff... by thread T1 (mutexes: write M0):
    #0 std::deque<...>::emplace_back<WorkItem>(WorkItem&&)
    #1 BuggyBoundedBuffer<WorkItem>::push(WorkItem)
        buggy/bounded_buffer_buggy.hpp:46
```

**The fix** is the correct version: hold the lock across the entire
check-and-mutate sequence, using `condition_variable::wait()` with a
predicate instead of a manual spin-check-then-lock pattern — so the
"check capacity" and "push" happen atomically with respect to other
threads. That's exactly what `src/bounded_buffer.hpp` does. Re-running
the same stress parameters against it under TSan reports zero races.

## Benchmark results

Throughput (items/sec) sweeping producer/consumer thread count and
buffer capacity, 200,000 items per producer:

| Producers | Consumers | Capacity | Throughput/s |
|-----------|-----------|----------|--------------|
| 1         | 1         | 8        | ~1,315,000   |
| 4         | 4         | 8        | ~713,000     |
| 16        | 16        | 8        | ~463,000     |
| 1         | 1         | 1024     | ~9,282,000   |
| 4         | 4         | 1024     | ~9,823,000   |
| 16        | 16        | 1024     | ~2,638,000   |

Full sweep in [`./benchmark`](src/benchmark.cpp) output.

**Takeaways:**

- **Small capacity (8) gets worse as threads increase.** With only 8
  slots, producers and consumers are constantly blocking on each
  other, so more threads just means more contention on the single
  mutex and more context switches, not more throughput.
- **Larger capacity (1024) scales well up to a point** — 4×4 threads
  actually beats 1×1, because there's enough slack in the buffer for
  producers and consumers to make progress without serializing on
  every single item. Past that point (16×16), contention on the one
  mutex dominates again and throughput drops.
- **The bottleneck is the single global mutex**, not the algorithm.
  A natural next step would be sharding the buffer (e.g. multiple
  sub-queues with hashed assignment, or a lock-free MPMC ring buffer)
  to reduce contention at high thread counts — left as a follow-up
  rather than in scope for this project.

## Project structure

```
src/
  bounded_buffer.hpp   correct implementation
  main.cpp              multi-producer/consumer correctness test
  benchmark.cpp          throughput sweep
buggy/
  bounded_buffer_buggy.hpp  intentionally broken (for the case study above)
  main_buggy.cpp             driver to reproduce the race
```
