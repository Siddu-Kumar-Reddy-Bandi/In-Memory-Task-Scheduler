# High-Performance In-Memory Task Scheduler (C++17)

A concurrent, durable in-memory task scheduling engine built in **C++17** using priority queues, hash maps, a multi-threaded worker pool, and Write-Ahead Logging (WAL) for crash recovery.

## Architecture

```
Producers ──► submit() / submit_named()
                 │
                 ├──► Write-Ahead Log (wal.log)  [Durable ADD/DONE/CANCEL/EXPIRE]
                 │
                 ▼
        ┌──────────────────────────┐
        │   TaskScheduler Core     │
        │  • delay_queue_ (min)    │  ──(due tasks)──► ready_queue_ (max-heap by priority)
        │  • tasks_ (unordered_map)│  ◄── O(1) cancel / state lookup / lazy deletion
        └──────────┬───────────────┘
                   │ std::condition_variable::wait_until
                   ▼
        ┌──────────────────────────┐
        │   Worker Thread Pool     │
        │  • Checks TTL expiration │
        │  • Executes callbacks    │
        └──────────────────────────┘
```

### Key Design Decisions
1. **Two-Queue Scheduling (`delay_queue_` + `ready_queue_`):** Delayed tasks wait in a min-heap ordered by `execute_at`; once due, they are promoted into a max-heap ordered by `priority` so high-priority ready work is never blocked behind future tasks.
2. **$O(1)$ Cancellation & Lazy Heap Deletion:** `std::unordered_map<TaskId, TaskEntry>` tracks task states (`Pending`, `Running`, `Completed`, `Cancelled`, `Expired`). Cancelling a task updates the map in $O(1)$, and workers lazily discard stale entries when popped.
3. **Zero Busy-Waiting Synchronization:** Workers sleep on `std::condition_variable::wait` or `wait_until(next_due_time)`, waking only on new submissions, earlier delayed tasks, or shutdown.
4. **Crash Recovery via Write-Ahead Logging (`WriteAheadLog`):** Durable tasks append hex-encoded `ADD`, `DONE`, `CANCEL`, and `EXPIRE` records to disk. On restart, `recover_from_wal()` replays the log and re-enqueues only tasks that never reached a terminal state.

## Build, Test & Benchmark (Linux / WSL2 / macOS / Windows)

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
ctest --test-dir build --output-on-failure
./build/benchmark_scheduler
./build/bookmyshow_demo
```

### Race-Condition Check (Linux / WSL2 with ThreadSanitizer)
```bash
cmake -S . -B build-tsan -DENABLE_TSAN=ON -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build-tsan -j
./build-tsan/test_scheduler
```

## Benchmarks (WSL2 Ubuntu, Release Build)

### 1. Scheduler Overhead (50,000 empty tasks)
| Threads | Time (ms) | Throughput (tasks/s) | Avg (µs) | P50 (µs) | P95 (µs) | P99 (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | 103.2 | 484,697.4 | 1,585.5 | 147.0 | 8,333.0 | 30,099.0 |
| 2 | 266.5 | 187,643.6 | 119.2 | 47.0 | 451.0 | 1,285.0 |
| 4 | 1,335.9 | 37,427.5 | 45.2 | 19.0 | 104.0 | 518.0 |
| 8 | 1,528.8 | 32,706.0 | 22.9 | 21.0 | 36.0 | 88.0 |

### 2. Concurrent CPU Workload (10,000 tasks, 25 µs work/task)
| Threads | Time (ms) | Throughput (tasks/s) | Avg (µs) | P50 (µs) | P95 (µs) | P99 (µs) |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | 263.4 | 37,970.9 | 130,761.5 | 129,317.0 | 249,315.0 | 257,313.0 |
| 2 | 134.6 | 74,295.1 | 65,082.0 | 62,005.0 | 126,727.0 | 127,750.0 |
| 4 | 75.5 | 132,444.3 | 28,808.6 | 29,852.0 | 61,473.0 | 66,622.0 |
| 8 | 269.9 | 37,056.0 | 180.6 | 14.0 | 1,029.0 | 4,013.0 |

**Key Takeaways:**
* **Peak Raw Dispatch Rate:** **484.7k tasks/sec** on 1 worker (no cross-thread wakeup overhead).
* **Multi-Core Workload Scaling:** Scales **3.49×** from 1 to 4 workers (**37.9k → 132.4k tasks/sec**) under 25 µs CPU tasks, while cutting P50 queueing latency from **129.3 ms → 29.9 ms** (and down to **14 µs** at 8 threads).
* **Tail-Latency vs. Contention Tradeoff:** At 8 threads on a single producer, workers drain faster than submission and hit mutex/wakeup contention—demonstrating the classic single-queue bottleneck (a natural next optimization would be sharded per-worker queues with work-stealing).
* **Thread Safety:** All 6 **GoogleTest** unit tests pass cleanly under **ThreadSanitizer (`-fsanitize=thread`)** with zero data races.

## Project Structure

```
task-scheduler/
├── CMakeLists.txt
├── include/
│   ├── task.hpp              # Task model, states, and stats structs
│   ├── task_scheduler.hpp    # Concurrent scheduler interface
│   └── wal.hpp               # Write-Ahead Log interface
├── src/
│   ├── task_scheduler.cpp    # Worker pool, dual-heap promotion, expiration, recovery
│   └── wal.cpp               # Append-only WAL persistence and log replay
├── tests/
│   └── test_scheduler.cpp    # GoogleTest suite (priority, delay, TTL, cancel, concurrency, WAL)
├── examples/
│   └── bookmyshow_demo.cpp   # Real-world seat-locking, payment timeout & crash-recovery demo
└── benchmarks/
    └── benchmark_scheduler.cpp # Multi-threaded throughput & tail-latency benchmark
```
