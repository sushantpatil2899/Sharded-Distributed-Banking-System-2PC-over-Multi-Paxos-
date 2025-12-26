#pragma once
#include <cstdint>
#include <string>
#include <sstream>

class Ballot {
public:
    Ballot() : term_no_(0), process_id_(0) {}

    Ballot(uint64_t term, uint32_t pid)
        : term_no_(term), process_id_(pid) {}

    uint64_t term_no() const { return term_no_; }
    uint32_t process_id() const { return process_id_; }

    void set_term(uint64_t t) { term_no_ = t; }
    void bump_term() { term_no_ += 1; }
    void set_process_id(uint32_t pid) { process_id_ = pid; }

    uint64_t encoded() const {
        return (term_no_ << 8) | (process_id_ & 0xFF);
    }

    bool operator<(const Ballot& other) const {
        if (term_no_ != other.term_no_) return term_no_ < other.term_no_;
        return process_id_ < other.process_id_;
    }

    bool operator>(const Ballot& other) const {
        return other < *this;
    }

    bool operator==(const Ballot& other) const {
        return term_no_ == other.term_no_ &&
               process_id_ == other.process_id_;
    }

    bool operator!=(const Ballot& other) const {
        return !(*this == other);
    }

    std::string to_string() const {
        std::ostringstream ss;
        ss << "(" << term_no_ << ", " << process_id_ << ")";
        return ss.str();
    }

private:
    uint64_t term_no_;
    uint32_t process_id_;
};

namespace std {
    template<>
    struct hash<Ballot> {
        size_t operator()(const Ballot& b) const noexcept {
            return std::hash<uint64_t>()(b.encoded());
        }
    };
}
