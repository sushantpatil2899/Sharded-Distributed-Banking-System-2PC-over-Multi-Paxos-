#pragma once
#include <sqlite3.h>
#include <string>
#include <unordered_map>
#include <mutex>
#include "logger.h"

class DBAccessor {
public:
    DBAccessor(const std::string& db_path, Logger* logger)
        : db_path_(db_path), logger_(logger)
    {
        //logger_->log(Logger::Level::INFO, "DBAccessor: Initializing with DB path = " + db_path_);
        
        std::string uri = "file:" + db_path_ + "?mmap_size=268435456";

        // int rc = sqlite3_open(db_path_.c_str(), &db_);
        int rc = sqlite3_open_v2(uri.c_str(), &db_, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, nullptr);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::ERROR, "Failed to open DB: " + std::string(sqlite3_errmsg(db_)));
            db_ = nullptr;
            return;
        }

        //logger_->log(Logger::Level::INFO, "DB opened successfully.");

        char* errMsg = nullptr;

        rc = sqlite3_exec(db_, "PRAGMA mmap_size = 268435456;", nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::WARN, std::string("Failed to set PRAGMA mmap_size = 268435456: ") + (errMsg ? errMsg : ""));
        } else {
            //logger_->log(Logger::Level::DEBUG, "PRAGMA mmap_size set to 268435456.");
        }
        if (errMsg) {
            sqlite3_free(errMsg);
            errMsg = nullptr;
        }

        rc = sqlite3_exec(db_, "PRAGMA cache_size = -100000;", nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::WARN, std::string("Failed to set PRAGMA cache_size = -100000: ") + (errMsg ? errMsg : ""));
        } else {
            //logger_->log(Logger::Level::DEBUG, "PRAGMA cache_size set to -100000.");
        }
        if (errMsg) {
            sqlite3_free(errMsg);
            errMsg = nullptr;
        }

        rc = sqlite3_exec(db_, "PRAGMA journal_mode=WAL;", nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::WARN, std::string("Failed to set PRAGMA journal_mode=WAL: ") + (errMsg ? errMsg : ""));
        } else {
            //logger_->log(Logger::Level::DEBUG,  "PRAGMA journal_mode set to WAL.");
        }
        if (errMsg) {
            sqlite3_free(errMsg);
            errMsg = nullptr;
        }

        rc = sqlite3_exec(db_, "PRAGMA wal_autocheckpoint = 1000;", nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::WARN, std::string("Failed to set PRAGMA wal_autocheckpoint = 1000: ") + (errMsg ? errMsg : ""));
        } else {
            //logger_->log(Logger::Level::DEBUG, "PRAGMA wal_autocheckpoint set to 1000.");
        }
        if (errMsg) {
            sqlite3_free(errMsg);
            errMsg = nullptr;
        }

        rc = sqlite3_exec(db_, "PRAGMA journal_size_limit = 33554432;", nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::WARN, std::string("Failed to set PRAGMA journal_size_limit = 33554432: ") + (errMsg ? errMsg : ""));
        } else {
            //logger_->log(Logger::Level::DEBUG, "PRAGMA journal_size_limit set to 33554432.");
        }
        if (errMsg) {
            sqlite3_free(errMsg);
            errMsg = nullptr;
        }

        rc = sqlite3_exec(db_, "PRAGMA read_uncommitted = 1;", nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::WARN, std::string("Failed to set PRAGMA read_uncommitted = 1: ") + (errMsg ? errMsg : ""));
        } else {
            //logger_->log(Logger::Level::DEBUG, "PRAGMA read_uncommitted set to 1.");
        }
        if (errMsg) {
            sqlite3_free(errMsg);
            errMsg = nullptr;
        }

        rc = sqlite3_exec(db_, "PRAGMA synchronous=NORMAL;", nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::WARN, std::string("Failed to set PRAGMA synchronous=NORMAL: ") + (errMsg ? errMsg : ""));
        } else {
            //logger_->log(Logger::Level::DEBUG, "PRAGMA synchronous set to NORMAL.");
        }
        if (errMsg) {
            sqlite3_free(errMsg);
            errMsg = nullptr;
        }

        rc = sqlite3_exec(db_, "PRAGMA temp_store=MEMORY;", nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::WARN, std::string("Failed to set PRAGMA temp_store=MEMORY: ") + (errMsg ? errMsg : ""));
        } else {
            //logger_->log(Logger::Level::DEBUG, "PRAGMA temp_store set to MEMORY.");
        }
        if (errMsg) {
            sqlite3_free(errMsg);
            errMsg = nullptr;
        }

        rc = sqlite3_busy_timeout(db_, 500);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::WARN, "Failed to set busy_timeout on DB connection.");
        } else {
            //logger_->log(Logger::Level::DEBUG, "busy_timeout set on DB connection.");
        }

        const char* read_sql = "SELECT value FROM data_state WHERE key = ?;";
        rc = sqlite3_prepare_v2(db_, read_sql, -1, &read_datapoint_stmt_, nullptr);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::ERROR, "Failed to prepare read_datapoint_stmt_: " + std::string(sqlite3_errmsg(db_)));
            read_datapoint_stmt_ = nullptr;
        }

        rc = sqlite3_prepare_v2(db_, "UPDATE data_state SET value = ? WHERE key = ?;", -1, &stmt_write_dp_, nullptr);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::ERROR, "Failed to prepare stmt_write_dp_: " + std::string(sqlite3_errmsg(db_)));
            stmt_write_dp_ = nullptr;
        }

        rc = sqlite3_prepare_v2(db_,
            "INSERT INTO write_ahead_log "
            "(sequence_number, request_digest, type, datapoint, old_value, new_value)"
            "VALUES (?, ?, ?, ?, ?, ?);",
            -1, &stmt_insert_wal_, nullptr);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::ERROR, "Failed to prepare stmt_insert_wal_: " + std::string(sqlite3_errmsg(db_)));
            stmt_insert_wal_ = nullptr;
        }

        rc = sqlite3_prepare_v2(db_,
            "DELETE FROM write_ahead_log "
            "WHERE sequence_number = ? "
            "AND (request_digest IS ? OR ? IS NULL) "
            "AND (type IS ? OR ? IS NULL);",
            -1, &stmt_delete_wal_, nullptr);
        if (rc != SQLITE_OK) {
            //logger_->log(Logger::Level::ERROR, "Failed to prepare stmt_delete_wal_: " + std::string(sqlite3_errmsg(db_)));
            stmt_delete_wal_ = nullptr;
        }

        // rc = sqlite3_prepare_v2(db_,
        //     "SELECT request_digest FROM data_locks WHERE key = ?;",
        //     -1, &stmt_lock_check_, nullptr);
        // if (rc != SQLITE_OK) {
        //     //logger_->log(Logger::Level::ERROR,
        //         "Failed to prepare stmt_lock_check_: " +
        //         std::string(sqlite3_errmsg(db_)));
        //     stmt_lock_check_ = nullptr;
        // }

        // rc = sqlite3_prepare_v2(db_,
        //     "INSERT INTO data_locks (key, request_digest) VALUES (?, ?);",
        //     -1, &stmt_lock_insert_, nullptr);
        // if (rc != SQLITE_OK) {
        //     //logger_->log(Logger::Level::ERROR,
        //         "Failed to prepare stmt_lock_insert_: " +
        //         std::string(sqlite3_errmsg(db_)));
        //     stmt_lock_insert_ = nullptr;
        // }

        // rc = sqlite3_prepare_v2(db_,
        //     "SELECT request_digest FROM data_locks WHERE key = ?;",
        //     -1, &stmt_unlock_check_, nullptr);
        // if (rc != SQLITE_OK) {
        //     //logger_->log(Logger::Level::ERROR,
        //         "Failed to prepare stmt_unlock_check_: " +
        //         std::string(sqlite3_errmsg(db_)));
        //     stmt_unlock_check_ = nullptr;
        // }

        // rc = sqlite3_prepare_v2(db_,
        //     "DELETE FROM data_locks WHERE key = ? AND request_digest = ?;",
        //     -1, &stmt_unlock_delete_, nullptr);
        // if (rc != SQLITE_OK) {
        //     //logger_->log(Logger::Level::ERROR,
        //         "Failed to prepare stmt_unlock_delete_: " +
        //         std::string(sqlite3_errmsg(db_)));
        //     stmt_unlock_delete_ = nullptr;
        // }

        // rc = sqlite3_prepare_v2(db_,
        //     "SELECT 1 FROM data_locks LIMIT 1;",
        //     -1, &stmt_lock_exists_, nullptr);

        // if (rc != SQLITE_OK) {
        //     //logger_->log(Logger::Level::ERROR,
        //         "Failed to prepare stmt_lock_exists_: " +
        //         std::string(sqlite3_errmsg(db_)));
        //     stmt_lock_exists_ = nullptr;
        // }

        // rc = sqlite3_prepare_v2(db_, "DELETE FROM data_locks;", -1, &stmt_clear_all_locks_, nullptr);
        // if (rc != SQLITE_OK) {
        //     //logger_->log(Logger::Level::ERROR,
        //         "Failed to prepare stmt_clear_all_locks_: " +
        //         std::string(sqlite3_errmsg(db_)));
        //     stmt_clear_all_locks_ = nullptr;
        // }
    }

    ~DBAccessor() {
        //logger_->log(Logger::Level::INFO, "DBAccessor destructor called.");
        if (read_datapoint_stmt_) {
            sqlite3_finalize(read_datapoint_stmt_);
            read_datapoint_stmt_ = nullptr;
        }
        if (stmt_write_dp_) {
            sqlite3_finalize(stmt_write_dp_);
            stmt_write_dp_ = nullptr;
        }
        if (stmt_insert_wal_) {
            sqlite3_finalize(stmt_insert_wal_);
            stmt_insert_wal_ = nullptr;
        }
        if (stmt_delete_wal_) {
            sqlite3_finalize(stmt_delete_wal_);
            stmt_delete_wal_ = nullptr;
        }
        if (db_) {
            sqlite3_close(db_);
            //logger_->log(Logger::Level::INFO, "DB closed.");
            db_ = nullptr;
        }
    }

    int read_datapoint(int key) {
        std::lock_guard<std::mutex> lock(db_mutex_);
        //logger_->log(Logger::Level::INFO, "read_datapoint: key=" + std::to_string(key));
        if (!db_) return -1;
        if (!read_datapoint_stmt_) {
            //logger_->log(Logger::Level::ERROR, "read_datapoint: prepared statement not initialized");
            return -1;
        }

        sqlite3_reset(read_datapoint_stmt_);
        sqlite3_clear_bindings(read_datapoint_stmt_);

        sqlite3_bind_int(read_datapoint_stmt_, 1, key);

        int value = -1;
        int rc = sqlite3_step(read_datapoint_stmt_);

        if (rc == SQLITE_ROW) {
            value = sqlite3_column_int(read_datapoint_stmt_, 0);
            //logger_->log(Logger::Level::DEBUG, "read_datapoint: Retrieved value = " + std::to_string(value));
        } else if (rc == SQLITE_DONE) {
            //logger_->log(Logger::Level::WARN, "read_datapoint: No entry found for key=" + std::to_string(key));
        } else {
            //logger_->log(Logger::Level::ERROR, "read_datapoint step failed: " + std::string(sqlite3_errmsg(db_)));
        }

        //logger_->log(Logger::Level::INFO, "read_datapoint: exit");
        return value;
    }

    bool write_datapoint(int key, int new_value) {
        //logger_->log(Logger::Level::INFO, "write_datapoint: key=" + std::to_string(key) + ", new_value=" + std::to_string(new_value));
        if (!db_) return false;
        if (!stmt_write_dp_) {
            //logger_->log(Logger::Level::ERROR, "write_datapoint: prepared statement not initialized");
            return false;
        }

        std::lock_guard<std::mutex> lock(db_mutex_);

        sqlite3_reset(stmt_write_dp_);
        sqlite3_clear_bindings(stmt_write_dp_);

        sqlite3_bind_int(stmt_write_dp_, 1, new_value);
        sqlite3_bind_int(stmt_write_dp_, 2, key);

        int rc = sqlite3_step(stmt_write_dp_);
        bool success = (rc == SQLITE_DONE);

        //logger_->log(Logger::Level::DEBUG, std::string("write_datapoint step result = ") + sqlite3_errstr(rc));

        //logger_->log(Logger::Level::INFO, std::string("write_datapoint exit -> ") + (success ? "true" : "false"));
        return success;
    }

    inline std::string shortDigest(const std::string &d) {
        if (d.size() <= 8) return d;
        return d.substr(0, 4) + "..." + d.substr(d.size() - 4);
    }

    bool lock_datapoint(int sender, int receiver, const std::string &request_digest)
    {
        //logger_->log(Logger::Level::DEBUG, "[lock_datapoint] ENTER sender=" + std::to_string(sender) + " receiver=" + std::to_string(receiver) + " digest=" + shortDigest(request_digest));

        std::lock_guard<std::mutex> guard(lockMx_);

        auto try_lock_key = [&](int key) -> int {
            //logger_->log(Logger::Level::DEBUG, "  [try_lock_key] key=" + std::to_string(key));

            auto it = lockMap_.find(key);
            if (it != lockMap_.end()) {
                // Already locked
                if (it->second == request_digest) {
                    //logger_->log(Logger::Level::DEBUG, "    key=" + std::to_string(key) + " already locked by same digest -> REENTRANT OK");
                    return 1;
                }
                //logger_->log(Logger::Level::DEBUG, "    key=" + std::to_string(key) + " locked by DIFFERENT digest -> FAIL");
                return 0;
            }

            // Acquire new lock
            lockMap_[key] = request_digest;
            //logger_->log(Logger::Level::DEBUG, "    key=" + std::to_string(key) + " newly locked");
            return 1;
        };

        // Single-key lock
        if (receiver == -1) {
            int res = try_lock_key(sender);
            //logger_->log(Logger::Level::DEBUG, "[lock_datapoint] EXIT single-key result=" + std::to_string(res == 1));
            return (res == 1);
        }

        // Two-key atomic lock
        //logger_->log(Logger::Level::DEBUG, "  Attempting ATOMIC lock for keys: " + std::to_string(sender) + " & " + std::to_string(receiver));

        int s = try_lock_key(sender);
        if (s != 1) {
            //logger_->log(Logger::Level::DEBUG, "[lock_datapoint] EXIT -> sender lock failed");
            return false;
        }

        int r = try_lock_key(receiver);
        if (r != 1) {
            //logger_->log(Logger::Level::DEBUG, "  receiver lock FAILED, rolling back sender lock");
            lockMap_.erase(sender);
            //logger_->log(Logger::Level::DEBUG, "[lock_datapoint] EXIT -> failure");
            return false;
        }

        //logger_->log(Logger::Level::DEBUG, "[lock_datapoint] EXIT -> SUCCESS");
        return true;
    }

    bool unlock_datapoint(int key, const std::string &request_digest)
    {
        //logger_->log(Logger::Level::DEBUG, "[unlock_datapoint] ENTER key=" + std::to_string(key) + " digest=" + shortDigest(request_digest));

        std::lock_guard<std::mutex> guard(lockMx_);

        auto it = lockMap_.find(key);
        if (it == lockMap_.end()) {
            //logger_->log(Logger::Level::DEBUG, "  key not locked -> nothing to do");
            //logger_->log(Logger::Level::DEBUG, "[unlock_datapoint] EXIT true");
            return true;
        }

        if (it->second != request_digest) {
            //logger_->log(Logger::Level::DEBUG, "  key locked but different digest holds it -> IGNORE unlock");
            //logger_->log(Logger::Level::DEBUG, "[unlock_datapoint] EXIT true");
            return true;
        }

        // We own the lock → unlock
        lockMap_.erase(it);
        //logger_->log(Logger::Level::DEBUG, "  key unlocked successfully (digest matched)");
        //logger_->log(Logger::Level::DEBUG, "[unlock_datapoint] EXIT true");
        return true;
    }

    bool insert_wal_log(int sequence_number, const std::string& request_digest, const std::string& type,
                        int datapoint = -1, int old_value = -1, int new_value = -1)
    {
        //logger_->log(Logger::Level::INFO, "insert_wal_log: seq=" + std::to_string(sequence_number) + ", digest=" + request_digest + ", type=" + type + ", datapoint=" + std::to_string(datapoint) + ", old_value=" + std::to_string(old_value) + ", new_value=" + std::to_string(new_value));

        if (!db_) return false;
        if (!stmt_insert_wal_) {
            //logger_->log(Logger::Level::ERROR, "insert_wal_log: prepared statement not initialized");
            return false;
        }

        std::lock_guard<std::mutex> lock(db_mutex_);

        sqlite3_reset(stmt_insert_wal_);
        sqlite3_clear_bindings(stmt_insert_wal_);

        sqlite3_bind_int(stmt_insert_wal_, 1, sequence_number);
        sqlite3_bind_text(stmt_insert_wal_, 2, request_digest.c_str(), -1, SQLITE_TRANSIENT);
        sqlite3_bind_text(stmt_insert_wal_, 3, type.c_str(), -1, SQLITE_TRANSIENT);

        (datapoint == -1) ? sqlite3_bind_null(stmt_insert_wal_, 4)
                        : sqlite3_bind_int(stmt_insert_wal_, 4, datapoint);

        (old_value == -1) ? sqlite3_bind_null(stmt_insert_wal_, 5)
                        : sqlite3_bind_int(stmt_insert_wal_, 5, old_value);

        (new_value == -1) ? sqlite3_bind_null(stmt_insert_wal_, 6)
                        : sqlite3_bind_int(stmt_insert_wal_, 6, new_value);

        int rc = sqlite3_step(stmt_insert_wal_);
        bool success = (rc == SQLITE_DONE);

        //logger_->log(Logger::Level::DEBUG, std::string("insert_wal_log result = ") + sqlite3_errstr(rc));

        //logger_->log(Logger::Level::INFO, std::string("insert_wal_log exit -> ") + (success ? "true" : "false"));

        return success;
    }

    bool delete_wal_log(int sequence_number, const std::string& request_digest = "", const std::string& type = "")
    {
        //logger_->log(Logger::Level::INFO, "delete_wal_log: seq=" + std::to_string(sequence_number) + ", digest=" + request_digest + ", type=" + type);

        if (!db_) return false;
        if (!stmt_delete_wal_) {
            //logger_->log(Logger::Level::ERROR, "delete_wal_log: prepared statement not initialized");
            return false;
        }

        std::lock_guard<std::mutex> lock(db_mutex_);

        sqlite3_reset(stmt_delete_wal_);
        sqlite3_clear_bindings(stmt_delete_wal_);

        int idx = 1;
        sqlite3_bind_int(stmt_delete_wal_, idx++, sequence_number);

        if (!request_digest.empty())
            sqlite3_bind_text(stmt_delete_wal_, idx++, request_digest.c_str(), -1, SQLITE_TRANSIENT);

        if (!type.empty())
            sqlite3_bind_text(stmt_delete_wal_, idx++, type.c_str(), -1, SQLITE_TRANSIENT);

        int rc = sqlite3_step(stmt_delete_wal_);
        bool success = (rc == SQLITE_DONE);

        //logger_->log(Logger::Level::DEBUG, std::string("delete_wal_log result = ") + sqlite3_errstr(rc));

        //logger_->log(Logger::Level::INFO, std::string("delete_wal_log exit -> ") + (success ? "true" : "false"));

        return success;
    }

    bool any_lock_exists()
    {
        std::lock_guard<std::mutex> guard(lockMx_);
        bool exists = !lockMap_.empty();

        //logger_->log(Logger::Level::DEBUG, "[any_lock_exists] result=" + std::to_string(exists));

        return exists;
    }

    using WalRow = std::unordered_map<std::string, std::string>;
    using WalResult = std::vector<WalRow>;

    bool retrieve_wal_logs(int sequence_number,
                        WalResult& rows_out)
    {
        std::lock_guard<std::mutex> lock(db_mutex_);

        //logger_->log(Logger::Level::INFO, "retrieve_wal_logs: seq=" + std::to_string(sequence_number));

        if (!db_) return false;

        std::string sql =
            "SELECT sequence_number, request_digest, type, datapoint, old_value, new_value "
            "FROM write_ahead_log WHERE sequence_number = ?";

        sql += ";";

        sqlite3_stmt* stmt = nullptr;

        if (sqlite3_prepare_v2(db_, sql.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
            //logger_->log(Logger::Level::ERROR, "retrieve_wal_logs prepare failed: " + std::string(sqlite3_errmsg(db_)));
            return false;
        }

        int idx = 1;
        sqlite3_bind_int(stmt, idx++, sequence_number);

        rows_out.clear();

        while (true) {
            int rc = sqlite3_step(stmt);

            if (rc == SQLITE_DONE) break;
            if (rc != SQLITE_ROW) {
                //logger_->log(Logger::Level::ERROR, "retrieve_wal_logs step error: " + std::string(sqlite3_errmsg(db_)));
                sqlite3_finalize(stmt);
                return false;
            }

            WalRow row;

            // Push all values as strings. NULL -> "" to simplify processing.
            row["sequence_number"] =
                std::to_string(sequence_number);

            row["request_digest"] =
                sqlite3_column_type(stmt, 1) == SQLITE_NULL
                ? "" : std::string(reinterpret_cast<const char*>(sqlite3_column_text(stmt, 1)));

            row["type"] =
                sqlite3_column_type(stmt, 2) == SQLITE_NULL
                ? "" : std::string(reinterpret_cast<const char*>(sqlite3_column_text(stmt, 2)));

            row["datapoint"] =
                sqlite3_column_type(stmt, 3) == SQLITE_NULL
                ? "" : std::to_string(sqlite3_column_int(stmt, 3));

            row["old_value"] =
                sqlite3_column_type(stmt, 4) == SQLITE_NULL
                ? "" : std::to_string(sqlite3_column_int(stmt, 4));

            row["new_value"] =
                sqlite3_column_type(stmt, 5) == SQLITE_NULL
                ? "" : std::to_string(sqlite3_column_int(stmt, 5));

            rows_out.push_back(std::move(row));
        }

        sqlite3_finalize(stmt);

        //logger_->log(Logger::Level::INFO, "retrieve_wal_logs exit -> " + std::to_string(rows_out.size()) + " rows");

        return true;
    }

    void clear_all_locks()
    {
        //logger_->log(Logger::Level::DEBUG, "[clear_all_locks] ENTER");

        std::lock_guard<std::mutex> guard(lockMx_);
        size_t count = lockMap_.size();
        lockMap_.clear();

        //logger_->log(Logger::Level::DEBUG, "[clear_all_locks] removed " + std::to_string(count) + " locks");
        //logger_->log(Logger::Level::DEBUG, "[clear_all_locks] EXIT");
    }

    bool retrieve_in_progress_seq_num(WalResult& rows_out)
    {
        //logger_->log(Logger::Level::INFO, "retrieve_in_progress_seq_num: Enter");

        if (!db_) return false;
        std::lock_guard<std::mutex> lock(db_mutex_);

        std::string sql =
            "SELECT distinct(sequence_number) FROM write_ahead_log";

        sql += ";";

        sqlite3_stmt* stmt = nullptr;

        if (sqlite3_prepare_v2(db_, sql.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
            //logger_->log(Logger::Level::ERROR, "retrieve_in_progress_seq_num prepare failed: " + std::string(sqlite3_errmsg(db_)));
            return false;
        }

        rows_out.clear();

        while (true) {
            int rc = sqlite3_step(stmt);

            if (rc == SQLITE_DONE) break;
            if (rc != SQLITE_ROW) {
                //logger_->log(Logger::Level::ERROR, "retrieve_in_progress_seq_num step error: " + std::string(sqlite3_errmsg(db_)));
                sqlite3_finalize(stmt);
                return false;
            }

            WalRow row;

            // Push all values as strings. NULL -> "" to simplify processing.
            row["sequence_number"] =
                sqlite3_column_type(stmt, 0) == SQLITE_NULL
                ? "" : std::string(reinterpret_cast<const char*>(sqlite3_column_text(stmt, 0)));

            rows_out.push_back(std::move(row));
        }

        sqlite3_finalize(stmt);

        //logger_->log(Logger::Level::INFO, "retrieve_wal_logs exit -> " + std::to_string(rows_out.size()) + " rows");

        return true;
    }

    bool retrieve_data_state_for_keys(const std::unordered_set<int>& keys,
                                  std::map<int, int>& result_out)
    {
        //logger_->log(Logger::Level::INFO, "retrieve_data_state_for_keys: Enter");

        result_out.clear();
        if (keys.empty()) {
            //logger_->log(Logger::Level::INFO, "retrieve_data_state_for_keys: No keys provided");
            return true;
        }

        if (!db_) return false;
        std::lock_guard<std::mutex> lock(db_mutex_);

        std::string sql = "SELECT key, value FROM data_state WHERE key IN (";
        bool first = true;
        for (size_t i = 0; i < keys.size(); i++) {
            sql += (first ? "?" : ",?");
            first = false;
        }
        sql += ");";

        sqlite3_stmt* stmt = nullptr;

        if (sqlite3_prepare_v2(db_, sql.c_str(), -1, &stmt, nullptr) != SQLITE_OK) {
            //logger_->log(Logger::Level::ERROR, "retrieve_data_state_for_keys prepare failed: " + std::string(sqlite3_errmsg(db_)));
            return false;
        }

        int index = 1;
        for (int key : keys) {
            sqlite3_bind_int(stmt, index++, key);
        }

        while (true) {
            int rc = sqlite3_step(stmt);

            if (rc == SQLITE_DONE) break;
            if (rc != SQLITE_ROW) {
                //logger_->log(Logger::Level::ERROR, "retrieve_data_state_for_keys step error: " + std::string(sqlite3_errmsg(db_)));
                sqlite3_finalize(stmt);
                return false;
            }

            int datapoint = sqlite3_column_int(stmt, 0);
            int balance   = sqlite3_column_int(stmt, 1);

            result_out[datapoint] = balance;
            // //logger_->log(Logger::Level::INFO, "retrieve_data_state_for_keys key: " + std::to_string(datapoint) + ", value: " + std::to_string(balance));
        }

        sqlite3_finalize(stmt);

        //logger_->log(Logger::Level::INFO, "retrieve_data_state_for_keys exit -> " + std::to_string(result_out.size()) + " rows");

        return true;
    }

private:
    sqlite3* db_ = nullptr;
    std::string db_path_;
    Logger* logger_;
    std::mutex db_mutex_;
    sqlite3_stmt* read_datapoint_stmt_ = nullptr;
    std::mutex read_stmt_mutex_;
    sqlite3_stmt* stmt_write_dp_ = nullptr;
    sqlite3_stmt* stmt_insert_wal_ = nullptr;
    sqlite3_stmt* stmt_delete_wal_ = nullptr;

    // sqlite3_stmt* stmt_lock_check_ = nullptr;
    // sqlite3_stmt* stmt_lock_insert_ = nullptr;

    // sqlite3_stmt* stmt_unlock_check_ = nullptr;
    // sqlite3_stmt* stmt_unlock_delete_ = nullptr;

    // sqlite3_stmt* stmt_lock_exists_ = nullptr;
    // sqlite3_stmt* stmt_clear_all_locks_ = nullptr;

    std::unordered_map<int, std::string> lockMap_;
    std::mutex lockMx_;
};
