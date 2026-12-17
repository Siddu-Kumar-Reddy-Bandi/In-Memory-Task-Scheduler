#pragma once

#include "task.hpp"
#include "wal.hpp"

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace scheduler {

class TaskScheduler {
public:
    explicit TaskScheduler(size_t num_workers = std::thread::hardware_concurrency(),
                           std::string wal_path = "");
    ~TaskScheduler();

    TaskScheduler(const TaskScheduler&) = delete;
    TaskScheduler& operator=(const TaskScheduler&) = delete;

    // Register a named handler so WAL-recovered tasks can invoke it after restart.
    void register_handler(const std::string& name, TaskHandler handler);

    // Recover pending tasks from the WAL (must be called after registering handlers).
    size_t recover_from_wal();

    // Submit an in-memory callback task.
    TaskId submit(TaskHandler callback,
                  int priority = 0,
                  std::chrono::milliseconds delay = std::chrono::milliseconds(0),
                  std::chrono::milliseconds ttl = std::chrono::milliseconds(0));

    // Submit a named durable task (persisted in WAL if wal_path was provided).
    TaskId submit_named(const std::string& handler_name,
                        const std::string& payload,
                        int priority = 0,
                        std::chrono::milliseconds delay = std::chrono::milliseconds(0),
                        std::chrono::milliseconds ttl = std::chrono::milliseconds(0));

    // Cancel a pending task in O(1) via hash map lookup (lazy heap removal).
    bool cancel(TaskId id);

    std::optional<TaskState> get_state(TaskId id) const;
    SchedulerStats stats() const;

    // Block until all pending and running tasks complete.
    void wait_idle();

    // Stop worker threads. If wait_for_pending is false, exits immediately and leaves
    // unstarted tasks in the WAL for crash-recovery testing.
    void shutdown(bool wait_for_pending = true);

private:
    struct ReadyEntry {
        int priority;
        TimePoint execute_at;
        uint64_t seq;
        TaskId id;

        bool operator<(const ReadyEntry& other) const {
            if (priority != other.priority) {
                return priority < other.priority;  // Higher priority first
            }
            if (execute_at != other.execute_at) {
                return execute_at > other.execute_at;  // Earlier due time first
            }
            return seq > other.seq;  // FIFO tie-breaker
        }
    };

    struct DelayEntry {
        TimePoint execute_at;
        TaskId id;

        bool operator<(const DelayEntry& other) const {
            return execute_at > other.execute_at;  // Min-heap by execute_at
        }
    };

    struct TaskEntry {
        Task task;
        TaskState state{TaskState::Pending};
        uint64_t seq{0};
    };

    void worker_loop();
    void promote_due_tasks_locked(TimePoint now);
    void mark_expired_locked(TaskEntry& entry, TaskId id);
    TaskId enqueue_internal(Task task, bool log_to_wal);

    static int64_t to_epoch_ms(TimePoint tp);
    static TimePoint from_epoch_ms(int64_t epoch_ms);

    std::vector<std::thread> workers_;
    mutable std::mutex mtx_;
    std::condition_variable cv_;
    std::condition_variable idle_cv_;

    std::priority_queue<ReadyEntry> ready_queue_;
    std::priority_queue<DelayEntry> delay_queue_;
    std::unordered_map<TaskId, TaskEntry> tasks_;
    std::unordered_map<std::string, TaskHandler> handlers_;

    WriteAheadLog wal_;
    bool wal_enabled_{false};

    bool stop_{false};
    bool wait_for_pending_on_stop_{true};
    size_t outstanding_{0};
    size_t waiting_workers_{0};
    std::atomic<TaskId> next_id_{1};
    uint64_t next_seq_{1};

    std::atomic<uint64_t> submitted_count_{0};
    std::atomic<uint64_t> completed_count_{0};
    std::atomic<uint64_t> cancelled_count_{0};
    std::atomic<uint64_t> expired_count_{0};
    std::atomic<uint64_t> recovered_count_{0};
};

}  // namespace scheduler
