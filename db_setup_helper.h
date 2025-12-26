#include <sqlite3.h>
#include <string>
#include <vector>
#include <filesystem>
#include <iostream>

using namespace std;

bool setupNodeDatabase(const string& node_id, const string& folder_path, const vector<int>& datapoint_range) {
    // Build DB file path
    string db_path = folder_path + "/" + node_id + ".db";

    sqlite3* db = nullptr;
    char* errMsg = nullptr;

    // 1. Open or create the database
    int rc = sqlite3_open(db_path.c_str(), &db);
    if (rc != SQLITE_OK) {
        cerr << "Cannot open database: " << sqlite3_errmsg(db) << endl;
        sqlite3_close(db);
        return false;
    }

    // --- STEP 2: Create/Clean "data_state" table ---

    // Check if table exists
    const char* check_data_state =
        "SELECT name FROM sqlite_master WHERE type='table' AND name='data_state';";

    bool data_state_exists = false;
    sqlite3_stmt* stmt;

    rc = sqlite3_prepare_v2(db, check_data_state, -1, &stmt, nullptr);
    if (rc == SQLITE_OK && sqlite3_step(stmt) == SQLITE_ROW) {
        data_state_exists = true;
    }
    sqlite3_finalize(stmt);

    if (!data_state_exists) {
        // Create the table
        const char* create_data_state =
            "CREATE TABLE data_state ("
            "key INTEGER PRIMARY KEY UNIQUE,"
            "value INTEGER NOT NULL DEFAULT 10"
            ");";

        rc = sqlite3_exec(db, create_data_state, nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            cerr << "Error creating data_state: " << errMsg << endl;
            sqlite3_free(errMsg);
        }
    } else {
        // Clean existing rows
        const char* delete_data_state = "DELETE FROM data_state;";
        sqlite3_exec(db, delete_data_state, nullptr, nullptr, nullptr);
    }

    // --- STEP 3: Insert datapoint_range rows into "data_state" ---

    sqlite3_exec(db, "BEGIN TRANSACTION;", nullptr, nullptr, nullptr);

    sqlite3_stmt* insertStmt;
    const char* insertSQL = "INSERT INTO data_state (key, value) VALUES (?, 10);";

    sqlite3_prepare_v2(db, insertSQL, -1, &insertStmt, nullptr);

    for (int key : datapoint_range) {
        sqlite3_bind_int(insertStmt, 1, key);
        sqlite3_step(insertStmt);
        sqlite3_reset(insertStmt);
    }

    sqlite3_finalize(insertStmt);
    sqlite3_exec(db, "COMMIT;", nullptr, nullptr, nullptr);

    // --- STEP 4: Create/Clean "data_locks" table ---

    const char* check_data_locks =
        "SELECT name FROM sqlite_master WHERE type='table' AND name='data_locks';";

    bool data_locks_exists = false;

    rc = sqlite3_prepare_v2(db, check_data_locks, -1, &stmt, nullptr);
    if (rc == SQLITE_OK && sqlite3_step(stmt) == SQLITE_ROW) {
        data_locks_exists = true;
    }
    sqlite3_finalize(stmt);

    if (!data_locks_exists) {
        const char* create_data_locks =
            "CREATE TABLE data_locks ("
            "key INTEGER PRIMARY KEY UNIQUE,"
            "type_of_lock TEXT NOT NULL DEFAULT 'EXCLUSIVE',"
            "request_digest TEXT"
            ");";

        rc = sqlite3_exec(db, create_data_locks, nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            cerr << "Error creating data_locks: " << errMsg << endl;
            sqlite3_free(errMsg);
        }
    } else {
        // Clean existing rows
        const char* delete_data_locks = "DELETE FROM data_locks;";
        sqlite3_exec(db, delete_data_locks, nullptr, nullptr, nullptr);
    }

    // --- STEP 5: Create/Clean "write_ahead_log" table ---

    const char* check_wal =
        "SELECT name FROM sqlite_master WHERE type='table' AND name='write_ahead_log';";

    bool wal_exists = false;

    rc = sqlite3_prepare_v2(db, check_wal, -1, &stmt, nullptr);
    if (rc == SQLITE_OK && sqlite3_step(stmt) == SQLITE_ROW) {
        wal_exists = true;
    }
    sqlite3_finalize(stmt);

    if (!wal_exists) {
        const char* create_wal =
            "CREATE TABLE write_ahead_log ("
            "sequence_number INTEGER,"
            "request_digest TEXT,"
            "type TEXT CHECK (type IN "
            "('START','COMMIT','ABORT','DATA_UPDATE','LOCK_ACQUIRED','LOCK_RELEASED')), "
            "datapoint INTEGER,"
            "old_value INTEGER,"
            "new_value INTEGER"
            ");";

        rc = sqlite3_exec(db, create_wal, nullptr, nullptr, &errMsg);
        if (rc != SQLITE_OK) {
            cerr << "Error creating write_ahead_log: " << errMsg << endl;
            sqlite3_free(errMsg);
        }
    } else {
        // Clean existing rows (truncate)
        const char* delete_wal = "DELETE FROM write_ahead_log;";
        sqlite3_exec(db, delete_wal, nullptr, nullptr, nullptr);
    }

    sqlite3_close(db);

    return true;
}
