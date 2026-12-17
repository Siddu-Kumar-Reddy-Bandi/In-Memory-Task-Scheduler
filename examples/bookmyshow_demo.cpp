#include "task_scheduler.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace scheduler;
using namespace std::chrono_literals;

namespace {

enum class SeatStatus {
    Available,
    Locked,
    Booked
};

struct Seat {
    SeatStatus status{SeatStatus::Available};
    std::string holder;
    TaskId release_task_id{0};
};

class BookingService {
public:
    explicit BookingService(std::string wal_path)
        : sched_(4, std::move(wal_path)) {
        for (const char* id : {"A1", "A2", "A3", "A4"}) {
            seats_[id] = Seat{};
        }

        sched_.register_handler("release_seat", [this](const std::string& payload) {
            // Payload format: "<seat_id>:<user>"
            auto sep = payload.find(':');
            std::string seat_id = (sep == std::string::npos) ? payload : payload.substr(0, sep);
            std::string user = (sep == std::string::npos) ? "" : payload.substr(sep + 1);

            std::lock_guard<std::mutex> lock(seat_mtx_);
            auto it = seats_.find(seat_id);
            if (it != seats_.end() &&
                it->second.status == SeatStatus::Locked &&
                (user.empty() || it->second.holder == user)) {
                it->second.status = SeatStatus::Available;
                it->second.holder.clear();
                it->second.release_task_id = 0;
                std::cout << "[TIMEOUT]  Seat " << seat_id
                          << " payment expired -> auto-released to Available.\n";
            }
        });
    }

    bool lock_seat(const std::string& seat_id,
                   const std::string& user,
                   std::chrono::milliseconds hold_duration) {
        std::lock_guard<std::mutex> lock(seat_mtx_);
        auto it = seats_.find(seat_id);
        if (it == seats_.end() || it->second.status != SeatStatus::Available) {
            std::cout << "[REJECTED] " << user << " failed to lock " << seat_id
                      << " (already locked/booked).\n";
            return false;
        }

        it->second.status = SeatStatus::Locked;
        it->second.holder = user;
        it->second.release_task_id = sched_.submit_named(
            "release_seat",
            seat_id + ":" + user,
            /*priority=*/10,
            /*delay=*/hold_duration
        );

        std::cout << "[LOCKED]   " << user << " locked seat " << seat_id
                  << " (hold=" << hold_duration.count() << "ms, timer task #"
                  << it->second.release_task_id << ")\n";
        return true;
    }

    bool confirm_payment(const std::string& seat_id, const std::string& user) {
        TaskId timer_to_cancel = 0;
        {
            std::lock_guard<std::mutex> lock(seat_mtx_);
            auto it = seats_.find(seat_id);
            if (it == seats_.end() ||
                it->second.status != SeatStatus::Locked ||
                it->second.holder != user) {
                std::cout << "[PAY FAIL] " << user << " cannot pay for " << seat_id << ".\n";
                return false;
            }
            it->second.status = SeatStatus::Booked;
            timer_to_cancel = it->second.release_task_id;
            it->second.release_task_id = 0;
        }

        bool cancelled = sched_.cancel(timer_to_cancel);
        std::cout << "[BOOKED]   " << user << " paid for seat " << seat_id
                  << " (cancelled timeout task #" << timer_to_cancel
                  << " -> " << (cancelled ? "ok" : "already fired") << ")\n";
        return true;
    }

    void restore_seat_state_from_db(const std::string& seat_id, SeatStatus status, const std::string& user) {
        std::lock_guard<std::mutex> lock(seat_mtx_);
        seats_[seat_id].status = status;
        seats_[seat_id].holder = user;
    }

    size_t recover_timers() {
        return sched_.recover_from_wal();
    }

    void wait_all() {
        sched_.wait_idle();
    }

    void simulate_crash() {
        sched_.shutdown(/*wait_for_pending=*/false);
    }

    void print_summary() const {
        std::lock_guard<std::mutex> lock(seat_mtx_);
        std::cout << "\n--- Final Seat Map ---\n";
        for (const char* id : {"A1", "A2", "A3", "A4"}) {
            const Seat& s = seats_.at(id);
            std::string label = "Available";
            if (s.status == SeatStatus::Locked) label = "Locked (" + s.holder + ")";
            if (s.status == SeatStatus::Booked) label = "Booked (" + s.holder + ")";
            std::cout << "  " << id << ": " << label << "\n";
        }
    }

private:
    mutable std::mutex seat_mtx_;
    std::unordered_map<std::string, Seat> seats_;
    TaskScheduler sched_;
};

}  // namespace

int main() {
    const std::string wal_path = "bookmyshow_demo_wal.log";
    std::remove(wal_path.c_str());

    std::cout << "=== BookMyShow Seat-Locking & Timeout Engine Demo ===\n\n";

    std::string winner;
    {
        BookingService bms(wal_path);

        // 1. Concurrent booking race on seat A1
        std::mutex win_mtx;
        std::thread t1([&]() {
            if (bms.lock_seat("A1", "Alice", 150ms)) {
                std::lock_guard<std::mutex> lk(win_mtx);
                winner = "Alice";
            }
        });
        std::thread t2([&]() {
            if (bms.lock_seat("A1", "Bob", 150ms)) {
                std::lock_guard<std::mutex> lk(win_mtx);
                winner = "Bob";
            }
        });
        t1.join();
        t2.join();

        // Winner completes payment on time -> cancels delayed release task in O(1)
        bms.confirm_payment("A1", winner);

        // 2. Charlie locks A2 and abandons checkout -> auto-released after 80ms
        bms.lock_seat("A2", "Charlie", 80ms);
        std::this_thread::sleep_for(130ms);

        // Now Diana can book A2 because the scheduler released it
        bms.lock_seat("A2", "Diana", 150ms);
        bms.confirm_payment("A2", "Diana");

        // 3. Eve locks A3, then server crashes before 120ms timer fires
        bms.lock_seat("A3", "Eve", 120ms);
        std::cout << "\n[STATE BEFORE CRASH]";
        bms.print_summary();
        std::cout << "\n[CRASH]    Simulating sudden server restart while A3 timer is pending...\n";
        bms.simulate_crash();
    }

    // 4. Server restarts: DB restores seat statuses and WAL restores pending release timer
    {
        BookingService recovered_bms(wal_path);
        recovered_bms.restore_seat_state_from_db("A1", SeatStatus::Booked, winner);
        recovered_bms.restore_seat_state_from_db("A2", SeatStatus::Booked, "Diana");
        recovered_bms.restore_seat_state_from_db("A3", SeatStatus::Locked, "Eve");
        size_t restored = recovered_bms.recover_timers();
        std::cout << "[RECOVER]  Restored " << restored << " pending timer(s) from WAL.\n";
        recovered_bms.wait_all();
        std::cout << "\n[STATE AFTER RECOVERY]";
        recovered_bms.print_summary();
    }

    std::remove(wal_path.c_str());
    return 0;
}
