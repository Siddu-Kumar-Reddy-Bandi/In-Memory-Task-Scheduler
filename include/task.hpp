#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <string>

namespace scheduler {

using Clock = std::chrono::steady_clock;
using SystemClock = std::chrono::system_clock;
using TimePoint = Clock::time_point;
using TaskId = uint64_t;
using TaskHandler = std::function<void(const std::string&)>;

enum class TaskState {
    Pending,
    Running,
    Completed,
    Cancelled,
    Expired
};

struct Task {
    TaskId id{0};
    int priority{0};
    TimePoint execute_at{Clock::now()};
    bool has_expiration{false};
    TimePoint expires_at{};
    bool durable{false};
    std::string handler_name;
    std::string payload;
    TaskHandler callback;
};

struct SchedulerStats {
    uint64_t submitted{0};
    uint64_t completed{0};
    uint64_t cancelled{0};
    uint64_t expired{0};
    uint64_t recovered{0};
};

}  // namespace scheduler
