#include "task_scheduler.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string>
#include <vector>

using namespace scheduler;

namespace {

struct BenchmarkResult {
    size_t threads;
    size_t total_tasks;
    double elapsed_ms;
    double throughput_tps;
    double avg_latency_us;
    double p50_latency_us;
    double p95_latency_us;
    double p99_latency_us;
};

void simulate_cpu_work(int microseconds) {
    if (microseconds <= 0) {
        return;
    }
    auto deadline = Clock::now() + std::chrono::microseconds(microseconds);
    volatile uint64_t acc = 0;
    while (Clock::now() < deadline) {
        acc = acc * 6364136223846793005ULL + 1ULL;
    }
}

BenchmarkResult run_benchmark(size_t num_workers, size_t total_tasks, int work_us) {
    TaskScheduler sched(num_workers);
    std::vector<int64_t> latencies_us(total_tasks, 0);
    std::vector<Clock::time_point> submit_times(total_tasks);
    std::atomic<size_t> done{0};

    auto bench_start = Clock::now();

    for (size_t i = 0; i < total_tasks; ++i) {
        submit_times[i] = Clock::now();
        sched.submit([i, work_us, &submit_times, &latencies_us, &done](const std::string&) {
            auto exec_time = Clock::now();
            latencies_us[i] = std::chrono::duration_cast<std::chrono::microseconds>(
                exec_time - submit_times[i]).count();
            simulate_cpu_work(work_us);
            done.fetch_add(1, std::memory_order_relaxed);
        }, static_cast<int>(i % 16));
    }

    sched.wait_idle();
    auto bench_end = Clock::now();

    double elapsed_ms = std::chrono::duration<double, std::milli>(bench_end - bench_start).count();
    double throughput = (static_cast<double>(total_tasks) / elapsed_ms) * 1000.0;

    std::sort(latencies_us.begin(), latencies_us.end());
    double sum = 0.0;
    for (int64_t v : latencies_us) {
        sum += static_cast<double>(v);
    }

    auto percentile = [&](double p) -> double {
        size_t idx = static_cast<size_t>(p * static_cast<double>(latencies_us.size() - 1));
        return static_cast<double>(latencies_us[idx]);
    };

    return BenchmarkResult{
        num_workers,
        total_tasks,
        elapsed_ms,
        throughput,
        sum / static_cast<double>(total_tasks),
        percentile(0.50),
        percentile(0.95),
        percentile(0.99)
    };
}

void print_suite(const std::string& title, size_t total_tasks, int work_us) {
    const std::vector<size_t> thread_counts = {1, 2, 4, 8};

    std::cout << "\n=== " << title << " (" << total_tasks << " tasks, "
              << work_us << " us work/task) ===\n";
    std::cout << std::left
              << std::setw(10) << "Threads"
              << std::setw(14) << "Time (ms)"
              << std::setw(18) << "Throughput (t/s)"
              << std::setw(14) << "Avg (us)"
              << std::setw(14) << "P50 (us)"
              << std::setw(14) << "P95 (us)"
              << std::setw(14) << "P99 (us)" << "\n";
    std::cout << std::string(98, '-') << "\n";

    for (size_t threads : thread_counts) {
        BenchmarkResult r = run_benchmark(threads, total_tasks, work_us);
        std::cout << std::left << std::fixed << std::setprecision(1)
                  << std::setw(10) << r.threads
                  << std::setw(14) << r.elapsed_ms
                  << std::setw(18) << r.throughput_tps
                  << std::setw(14) << r.avg_latency_us
                  << std::setw(14) << r.p50_latency_us
                  << std::setw(14) << r.p95_latency_us
                  << std::setw(14) << r.p99_latency_us << "\n";
    }
}

}  // namespace

int main() {
    print_suite("Scheduler Overhead Benchmark", 50000, 0);
    print_suite("Concurrent CPU Workload Benchmark", 10000, 25);
    return 0;
}
