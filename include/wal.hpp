#pragma once

#include <cstdint>
#include <fstream>
#include <mutex>
#include <string>
#include <vector>

namespace scheduler {

struct WalRecord {
    uint64_t id{0};
    int priority{0};
    int64_t execute_at_epoch_ms{0};
    int64_t expires_at_epoch_ms{-1};  // -1 indicates no expiration
    std::string handler_name;
    std::string payload;
};

/**
 * Append-only Write-Ahead Log for durable task state tracking and crash recovery.
 * Log format:
 *   ADD <id> <priority> <exec_epoch_ms> <exp_epoch_ms> <handler_hex> <payload_hex>
 *   DONE <id>
 *   CANCEL <id>
 *   EXPIRE <id>
 */
class WriteAheadLog {
public:
    explicit WriteAheadLog(std::string file_path);
    ~WriteAheadLog();

    WriteAheadLog(const WriteAheadLog&) = delete;
    WriteAheadLog& operator=(const WriteAheadLog&) = delete;

    void log_add(const WalRecord& record);
    void log_done(uint64_t task_id);
    void log_cancel(uint64_t task_id);
    void log_expire(uint64_t task_id);

    // Replays the log file and returns only tasks that were added but never finished.
    std::vector<WalRecord> recover_pending();

    // Clears the log file (useful in tests or after compaction).
    void clear();

private:
    void append_line(const std::string& line);
    static std::string to_hex(const std::string& input);
    static std::string from_hex(const std::string& hex);

    std::string file_path_;
    std::ofstream out_;
    std::mutex wal_mtx_;
};

}  // namespace scheduler
