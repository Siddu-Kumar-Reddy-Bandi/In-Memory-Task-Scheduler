#include "task_scheduler.hpp"

#include <algorithm>

namespace scheduler {

TaskScheduler::TaskScheduler(size_t num_workers, std::string wal_path)
    : wal_(wal_path), wal_enabled_(!wal_path.empty()) {
    size_t worker_count = std::max<size_t>(1, num_workers);
    workers_.reserve(worker_count);
    for (size_t i = 0; i < worker_count; ++i) {
        workers_.emplace_back(&TaskScheduler::worker_loop, this);
    }
}

TaskScheduler::~TaskScheduler() {
    shutdown(true);
}

void TaskScheduler::register_handler(const std::string& name, TaskHandler handler) {
    std::lock_guard<std::mutex> lock(mtx_);
    handlers_[name] = std::move(handler);
}

size_t TaskScheduler::recover_from_wal() {
    if (!wal_enabled_) {
        return 0;
    }

    auto records = wal_.recover_pending();
    size_t restored = 0;
    TaskId max_seen_id = 0;

    for (const auto& rec : records) {
        max_seen_id = std::max(max_seen_id, rec.id);

        TaskHandler handler;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            auto it = handlers_.find(rec.handler_name);
            if (it != handlers_.end()) {
                handler = it->second;
            }
        }

        Task t;
        t.id = rec.id;
        t.priority = rec.priority;
        t.execute_at = from_epoch_ms(rec.execute_at_epoch_ms);
        if (rec.expires_at_epoch_ms >= 0) {
            t.has_expiration = true;
            t.expires_at = from_epoch_ms(rec.expires_at_epoch_ms);
        }
        t.handler_name = rec.handler_name;
        t.payload = rec.payload;
        t.durable = true;
        t.callback = std::move(handler);

        enqueue_internal(std::move(t), /*log_to_wal=*/false);
        ++restored;
    }

    if (max_seen_id > 0) {
        TaskId expected = next_id_.load();
        while (expected <= max_seen_id &&
               !next_id_.compare_exchange_weak(expected, max_seen_id + 1)) {
        }
    }

    recovered_count_.fetch_add(restored);
    return restored;
}

TaskId TaskScheduler::submit(TaskHandler callback,
                             int priority,
                             std::chrono::milliseconds delay,
                             std::chrono::milliseconds ttl) {
    TimePoint now = Clock::now();
    Task t;
    t.id = next_id_.fetch_add(1);
    t.priority = priority;
    t.execute_at = now + delay;
    if (ttl.count() > 0) {
        t.has_expiration = true;
        t.expires_at = now + ttl;
    }
    t.callback = std::move(callback);
    return enqueue_internal(std::move(t), /*log_to_wal=*/false);
}

TaskId TaskScheduler::submit_named(const std::string& handler_name,
                                   const std::string& payload,
                                   int priority,
                                   std::chrono::milliseconds delay,
                                   std::chrono::milliseconds ttl) {
    TimePoint now = Clock::now();
    Task t;
    t.id = next_id_.fetch_add(1);
    t.priority = priority;
    t.execute_at = now + delay;
    if (ttl.count() > 0) {
        t.has_expiration = true;
        t.expires_at = now + ttl;
    }
    t.handler_name = handler_name;
    t.payload = payload;
    t.durable = wal_enabled_;

    {
        std::lock_guard<std::mutex> lock(mtx_);
        auto it = handlers_.find(handler_name);
        if (it != handlers_.end()) {
            t.callback = it->second;
        }
    }

    return enqueue_internal(std::move(t), /*log_to_wal=*/wal_enabled_);
}

TaskId TaskScheduler::enqueue_internal(Task task, bool log_to_wal) {
    TaskId id = task.id;

    if (log_to_wal && wal_enabled_) {
        WalRecord rec;
        rec.id = task.id;
        rec.priority = task.priority;
        rec.execute_at_epoch_ms = to_epoch_ms(task.execute_at);
        rec.expires_at_epoch_ms = task.has_expiration ? to_epoch_ms(task.expires_at) : -1;
        rec.handler_name = task.handler_name;
        rec.payload = task.payload;
        wal_.log_add(rec);
    }

    bool wake_all = false;
    bool should_notify = false;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        uint64_t seq = next_seq_++;
        TimePoint now = Clock::now();

        if (task.execute_at <= now) {
            ready_queue_.push(ReadyEntry{task.priority, task.execute_at, seq, id});
            should_notify = (waiting_workers_ > 0);
        } else {
            delay_queue_.push(DelayEntry{task.execute_at, id});
            wake_all = (waiting_workers_ > 0);  // A waiting worker may need to adjust wait_until deadline
        }

        tasks_.emplace(id, TaskEntry{std::move(task), TaskState::Pending, seq});
        ++outstanding_;
    }

    submitted_count_.fetch_add(1);
    if (wake_all) {
        cv_.notify_all();
    } else if (should_notify) {
        cv_.notify_one();
    }
    return id;
}

bool TaskScheduler::cancel(TaskId id) {
    bool cancelled = false;
    bool is_durable = false;
    bool now_idle = false;
    {
        std::lock_guard<std::mutex> lock(mtx_);
        auto it = tasks_.find(id);
        if (it != tasks_.end() && it->second.state == TaskState::Pending) {
            it->second.state = TaskState::Cancelled;
            cancelled = true;
            is_durable = it->second.task.durable;
            --outstanding_;
            now_idle = (outstanding_ == 0);
        }
    }

    if (cancelled) {
        if (wal_enabled_ && is_durable) {
            wal_.log_cancel(id);
        }
        cancelled_count_.fetch_add(1);
        if (now_idle) {
            idle_cv_.notify_all();
        }
    }
    return cancelled;
}

std::optional<TaskState> TaskScheduler::get_state(TaskId id) const {
    std::lock_guard<std::mutex> lock(mtx_);
    auto it = tasks_.find(id);
    if (it == tasks_.end()) {
        return std::nullopt;
    }
    return it->second.state;
}

SchedulerStats TaskScheduler::stats() const {
    return SchedulerStats{
        submitted_count_.load(),
        completed_count_.load(),
        cancelled_count_.load(),
        expired_count_.load(),
        recovered_count_.load()
    };
}

void TaskScheduler::wait_idle() {
    std::unique_lock<std::mutex> lock(mtx_);
    idle_cv_.wait(lock, [this]() { return outstanding_ == 0; });
}

void TaskScheduler::shutdown(bool wait_for_pending) {
    {
        std::lock_guard<std::mutex> lock(mtx_);
        if (stop_ && workers_.empty()) {
            return;
        }
        stop_ = true;
        wait_for_pending_on_stop_ = wait_for_pending;
    }
    cv_.notify_all();

    for (auto& worker : workers_) {
        if (worker.joinable()) {
            worker.join();
        }
    }
    workers_.clear();
}

void TaskScheduler::mark_expired_locked(TaskEntry& entry, TaskId id) {
    entry.state = TaskState::Expired;
    --outstanding_;
    if (wal_enabled_ && entry.task.durable) {
        wal_.log_expire(id);
    }
    expired_count_.fetch_add(1);
    if (outstanding_ == 0) {
        idle_cv_.notify_all();
    }
}

void TaskScheduler::promote_due_tasks_locked(TimePoint now) {
    size_t promoted = 0;
    while (!delay_queue_.empty() && delay_queue_.top().execute_at <= now) {
        DelayEntry de = delay_queue_.top();
        delay_queue_.pop();

        auto it = tasks_.find(de.id);
        if (it == tasks_.end() || it->second.state != TaskState::Pending) {
            continue;
        }

        if (it->second.task.has_expiration && now > it->second.task.expires_at) {
            mark_expired_locked(it->second, de.id);
            continue;
        }

        ready_queue_.push(ReadyEntry{
            it->second.task.priority,
            it->second.task.execute_at,
            it->second.seq,
            de.id
        });
        ++promoted;
    }

    if (promoted > 1) {
        cv_.notify_all();
    }
}

void TaskScheduler::worker_loop() {
    while (true) {
        Task task_to_run;
        bool has_task = false;

        {
            std::unique_lock<std::mutex> lock(mtx_);

            while (true) {
                if (stop_ && !wait_for_pending_on_stop_) {
                    return;
                }

                TimePoint now = Clock::now();
                promote_due_tasks_locked(now);

                while (!ready_queue_.empty()) {
                    ReadyEntry top = ready_queue_.top();
                    ready_queue_.pop();

                    auto it = tasks_.find(top.id);
                    if (it == tasks_.end() || it->second.state != TaskState::Pending) {
                        continue;  // Lazy deletion of cancelled/expired entry
                    }

                    if (it->second.task.has_expiration && now > it->second.task.expires_at) {
                        mark_expired_locked(it->second, top.id);
                        continue;
                    }

                    it->second.state = TaskState::Running;
                    task_to_run = it->second.task;
                    has_task = true;
                    break;
                }

                if (has_task) {
                    break;
                }

                if (stop_ && ready_queue_.empty() && delay_queue_.empty()) {
                    return;
                }

                if (!delay_queue_.empty()) {
                    TimePoint wake_time = delay_queue_.top().execute_at;
                    ++waiting_workers_;
                    cv_.wait_until(lock, wake_time);
                    --waiting_workers_;
                } else {
                    ++waiting_workers_;
                    cv_.wait(lock);
                    --waiting_workers_;
                }
            }
        }

        if (task_to_run.callback) {
            task_to_run.callback(task_to_run.payload);
        }

        bool now_idle = false;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            auto it = tasks_.find(task_to_run.id);
            if (it != tasks_.end() && it->second.state == TaskState::Running) {
                it->second.state = TaskState::Completed;
            }
            --outstanding_;
            now_idle = (outstanding_ == 0);
        }

        if (wal_enabled_ && task_to_run.durable) {
            wal_.log_done(task_to_run.id);
        }
        completed_count_.fetch_add(1);

        if (now_idle) {
            idle_cv_.notify_all();
        }
    }
}

int64_t TaskScheduler::to_epoch_ms(TimePoint tp) {
    auto delta = std::chrono::duration_cast<std::chrono::milliseconds>(tp - Clock::now());
    auto sys_tp = SystemClock::now() + delta;
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        sys_tp.time_since_epoch()).count();
}

TimePoint TaskScheduler::from_epoch_ms(int64_t epoch_ms) {
    auto sys_now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
        SystemClock::now().time_since_epoch()).count();
    return Clock::now() + std::chrono::milliseconds(epoch_ms - sys_now_ms);
}

}  // namespace scheduler
