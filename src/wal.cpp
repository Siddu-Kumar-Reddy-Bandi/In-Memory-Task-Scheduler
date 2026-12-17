#include "wal.hpp"

#include <sstream>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>

namespace scheduler {

WriteAheadLog::WriteAheadLog(std::string file_path)
    : file_path_(std::move(file_path)) {
    if (!file_path_.empty()) {
        out_.open(file_path_, std::ios::app);
        if (!out_.is_open()) {
            throw std::runtime_error("Failed to open WAL file: " + file_path_);
        }
    }
}

WriteAheadLog::~WriteAheadLog() {
    std::lock_guard<std::mutex> lock(wal_mtx_);
    if (out_.is_open()) {
        out_.flush();
        out_.close();
    }
}

void WriteAheadLog::log_add(const WalRecord& record) {
    std::ostringstream oss;
    oss << "ADD "
        << record.id << ' '
        << record.priority << ' '
        << record.execute_at_epoch_ms << ' '
        << record.expires_at_epoch_ms << ' '
        << to_hex(record.handler_name) << ' '
        << to_hex(record.payload);
    append_line(oss.str());
}

void WriteAheadLog::log_done(uint64_t task_id) {
    append_line("DONE " + std::to_string(task_id));
}

void WriteAheadLog::log_cancel(uint64_t task_id) {
    append_line("CANCEL " + std::to_string(task_id));
}

void WriteAheadLog::log_expire(uint64_t task_id) {
    append_line("EXPIRE " + std::to_string(task_id));
}

std::vector<WalRecord> WriteAheadLog::recover_pending() {
    std::lock_guard<std::mutex> lock(wal_mtx_);
    if (file_path_.empty()) {
        return {};
    }

    if (out_.is_open()) {
        out_.flush();
    }

    std::ifstream in(file_path_);
    if (!in.is_open()) {
        return {};
    }

    std::unordered_map<uint64_t, WalRecord> pending_map;
    std::vector<uint64_t> insertion_order;
    std::unordered_set<uint64_t> terminal_ids;

    std::string line;
    while (std::getline(in, line)) {
        if (line.empty()) {
            continue;
        }
        std::istringstream iss(line);
        std::string op;
        iss >> op;

        if (op == "ADD") {
            WalRecord rec;
            std::string handler_hex;
            std::string payload_hex;
            if (iss >> rec.id >> rec.priority >> rec.execute_at_epoch_ms
                    >> rec.expires_at_epoch_ms >> handler_hex >> payload_hex) {
                rec.handler_name = from_hex(handler_hex);
                rec.payload = from_hex(payload_hex);
                if (pending_map.find(rec.id) == pending_map.end()) {
                    insertion_order.push_back(rec.id);
                }
                pending_map[rec.id] = std::move(rec);
                terminal_ids.erase(rec.id);
            }
        } else if (op == "DONE" || op == "CANCEL" || op == "EXPIRE") {
            uint64_t id = 0;
            if (iss >> id) {
                terminal_ids.insert(id);
                pending_map.erase(id);
            }
        }
    }

    std::vector<WalRecord> result;
    result.reserve(pending_map.size());
    for (uint64_t id : insertion_order) {
        if (terminal_ids.find(id) == terminal_ids.end()) {
            auto it = pending_map.find(id);
            if (it != pending_map.end()) {
                result.push_back(it->second);
            }
        }
    }
    return result;
}

void WriteAheadLog::clear() {
    std::lock_guard<std::mutex> lock(wal_mtx_);
    if (file_path_.empty()) {
        return;
    }
    if (out_.is_open()) {
        out_.close();
    }
    out_.open(file_path_, std::ios::trunc);
}

void WriteAheadLog::append_line(const std::string& line) {
    if (file_path_.empty()) {
        return;
    }
    std::lock_guard<std::mutex> lock(wal_mtx_);
    if (out_.is_open()) {
        out_ << line << '\n';
        out_.flush();
    }
}

std::string WriteAheadLog::to_hex(const std::string& input) {
    static constexpr char kHexDigits[] = "0123456789abcdef";
    if (input.empty()) {
        return "-";
    }
    std::string out;
    out.reserve(input.size() * 2);
    for (unsigned char c : input) {
        out.push_back(kHexDigits[(c >> 4) & 0x0F]);
        out.push_back(kHexDigits[c & 0x0F]);
    }
    return out;
}

std::string WriteAheadLog::from_hex(const std::string& hex) {
    if (hex == "-" || hex.size() % 2 != 0) {
        return "";
    }
    auto hex_val = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return 10 + (c - 'a');
        if (c >= 'A' && c <= 'F') return 10 + (c - 'A');
        return 0;
    };
    std::string out;
    out.reserve(hex.size() / 2);
    for (size_t i = 0; i < hex.size(); i += 2) {
        char decoded = static_cast<char>((hex_val(hex[i]) << 4) | hex_val(hex[i + 1]));
        out.push_back(decoded);
    }
    return out;
}

}  // namespace scheduler
