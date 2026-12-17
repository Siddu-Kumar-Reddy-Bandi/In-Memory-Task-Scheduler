#include "task_scheduler.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

using namespace scheduler;
using namespace std::chrono_literals;

TEST(TaskSchedulerTest, PriorityOrdering) {
    TaskScheduler sched(1);
    std::mutex gate_mtx;
    std::mutex order_mtx;
    std::vector<int> order;
    std::atomic<bool> barrier_started{false};

    gate_mtx.lock();
    sched.submit([&](const std::string&) {
        barrier_started.store(true);
        std::lock_guard<std::mutex> lock(gate_mtx);
    }, /*priority=*/1000);

    while (!barrier_started.load()) {
        std::this_thread::sleep_for(1ms);
    }

    sched.submit([&](const std::string&) {
        std::lock_guard<std::mutex> lock(order_mtx);
        order.push_back(1);
    }, /*priority=*/1);

    sched.submit([&](const std::string&) {
        std::lock_guard<std::mutex> lock(order_mtx);
        order.push_back(100);
    }, /*priority=*/100);

    sched.submit([&](const std::string&) {
        std::lock_guard<std::mutex> lock(order_mtx);
        order.push_back(50);
    }, /*priority=*/50);

    gate_mtx.unlock();
    sched.wait_idle();

    EXPECT_EQ(order, (std::vector<int>{100, 50, 1}));
}

TEST(TaskSchedulerTest, DelayedExecution) {
    TaskScheduler sched(2);
    auto start = Clock::now();
    std::atomic<bool> immediate_done{false};
    std::atomic<bool> delayed_done{false};
    Clock::time_point delayed_time;

    sched.submit([&](const std::string&) {
        delayed_time = Clock::now();
        delayed_done.store(true);
    }, /*priority=*/10, /*delay=*/60ms);

    sched.submit([&](const std::string&) {
        immediate_done.store(true);
    }, /*priority=*/1, /*delay=*/0ms);

    sched.wait_idle();
    EXPECT_TRUE(immediate_done.load());
    EXPECT_TRUE(delayed_done.load());
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(delayed_time - start);
    EXPECT_GE(elapsed.count(), 45);
}

TEST(TaskSchedulerTest, TaskExpiration) {
    TaskScheduler sched(1);
    std::mutex gate_mtx;
    std::atomic<bool> barrier_started{false};
    std::atomic<bool> expired_task_ran{false};

    gate_mtx.lock();
    sched.submit([&](const std::string&) {
        barrier_started.store(true);
        std::lock_guard<std::mutex> lock(gate_mtx);
    }, /*priority=*/100);

    while (!barrier_started.load()) {
        std::this_thread::sleep_for(1ms);
    }

    TaskId exp_id = sched.submit([&](const std::string&) {
        expired_task_ran.store(true);
    }, /*priority=*/10, /*delay=*/0ms, /*ttl=*/20ms);

    std::this_thread::sleep_for(50ms);
    gate_mtx.unlock();
    sched.wait_idle();

    EXPECT_FALSE(expired_task_ran.load());
    EXPECT_EQ(sched.get_state(exp_id), TaskState::Expired);
    EXPECT_EQ(sched.stats().expired, 1u);
}

TEST(TaskSchedulerTest, TaskCancellation) {
    TaskScheduler sched(1);
    std::mutex gate_mtx;
    std::atomic<bool> barrier_started{false};
    std::atomic<bool> cancelled_ran{false};
    std::atomic<bool> active_ran{false};

    gate_mtx.lock();
    sched.submit([&](const std::string&) {
        barrier_started.store(true);
        std::lock_guard<std::mutex> lock(gate_mtx);
    }, /*priority=*/100);

    while (!barrier_started.load()) {
        std::this_thread::sleep_for(1ms);
    }

    TaskId cancel_id = sched.submit([&](const std::string&) {
        cancelled_ran.store(true);
    }, /*priority=*/50);

    TaskId active_id = sched.submit([&](const std::string&) {
        active_ran.store(true);
    }, /*priority=*/10);

    EXPECT_TRUE(sched.cancel(cancel_id));
    EXPECT_FALSE(sched.cancel(cancel_id));

    gate_mtx.unlock();
    sched.wait_idle();

    EXPECT_FALSE(cancelled_ran.load());
    EXPECT_TRUE(active_ran.load());
    EXPECT_EQ(sched.get_state(cancel_id), TaskState::Cancelled);
    EXPECT_EQ(sched.get_state(active_id), TaskState::Completed);
}

TEST(TaskSchedulerTest, ConcurrentProducersConsumers) {
    TaskScheduler sched(4);
    constexpr int kProducers = 4;
    constexpr int kTasksPerProducer = 1000;
    std::atomic<int> executed{0};

    std::vector<std::thread> producers;
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p]() {
            for (int i = 0; i < kTasksPerProducer; ++i) {
                sched.submit([&](const std::string&) {
                    executed.fetch_add(1, std::memory_order_relaxed);
                }, /*priority=*/(p + i) % 10);
            }
        });
    }

    for (auto& t : producers) {
        t.join();
    }
    sched.wait_idle();

    EXPECT_EQ(executed.load(), kProducers * kTasksPerProducer);
    EXPECT_EQ(sched.stats().completed, static_cast<uint64_t>(kProducers * kTasksPerProducer));
}

TEST(TaskSchedulerTest, WalCrashRecovery) {
    const std::string wal_file = "test_recovery_wal.log";
    std::remove(wal_file.c_str());

    {
        TaskScheduler sched(1, wal_file);
        std::mutex gate_mtx;
        std::atomic<bool> barrier_started{false};

        sched.register_handler("job", [](const std::string&) {});

        gate_mtx.lock();
        sched.submit([&](const std::string&) {
            barrier_started.store(true);
            std::lock_guard<std::mutex> lock(gate_mtx);
        }, /*priority=*/1000);

        while (!barrier_started.load()) {
            std::this_thread::sleep_for(1ms);
        }

        sched.submit_named("job", "payload one", /*priority=*/10);
        TaskId cancel_id = sched.submit_named("job", "payload cancelled", /*priority=*/5);
        sched.submit_named("job", "payload two", /*priority=*/1);
        ASSERT_TRUE(sched.cancel(cancel_id));

        gate_mtx.unlock();
        sched.shutdown(/*wait_for_pending=*/false);
    }

    {
        TaskScheduler recovered_sched(2, wal_file);
        std::mutex out_mtx;
        std::vector<std::string> executed_payloads;

        recovered_sched.register_handler("job", [&](const std::string& payload) {
            std::lock_guard<std::mutex> lock(out_mtx);
            executed_payloads.push_back(payload);
        });

        size_t restored = recovered_sched.recover_from_wal();
        ASSERT_EQ(restored, 2u);
        recovered_sched.wait_idle();

        ASSERT_EQ(executed_payloads.size(), 2u);
        EXPECT_TRUE(executed_payloads[0] == "payload one" || executed_payloads[1] == "payload one");
        EXPECT_TRUE(executed_payloads[0] == "payload two" || executed_payloads[1] == "payload two");
    }

    std::remove(wal_file.c_str());
}
