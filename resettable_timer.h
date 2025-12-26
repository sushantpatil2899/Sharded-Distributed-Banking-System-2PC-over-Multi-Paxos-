#pragma once
#include <thread>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <chrono>
#include <functional>
#include <string>
#include <sstream>
#include <ctime>

using namespace std;
using std::chrono::duration_cast;
using std::chrono::milliseconds;
using std::chrono::system_clock;

class ResettableTimer {
public:
    ResettableTimer() 
        : stop_(false), active_(false), reset_(false)
    {
        //cout << timestamp() + " " + "[Timer] Constructor called" << endl;
    }

    ~ResettableTimer() {
        //cout << timestamp() + " " + "[Timer] Destructor called -> stopping timer" << endl;
        stop();
    }

    void start(chrono::milliseconds duration, function<void()> callback) {
        //cout << timestamp() + " " + "[Timer] start() called" << endl;

        {
            lock_guard<mutex> lock(mtx_);
            //cout << timestamp() + " " + string("[Timer] start(): setting duration=") + to_string(duration.count()) + " reset_=false active_=true stop_=false" << endl;

            duration_ = duration;
            callback_ = move(callback);
            active_   = true;
            reset_    = false;
            stop_     = false;
        }

        cv_.notify_one();
        //cout << timestamp() + " " + "[Timer] start(): cv_.notify_one() invoked" << endl;

        if (!worker_.joinable()) {
            //cout << timestamp() + " " + "[Timer] start(): launching worker thread" << endl;
            worker_ = thread(&ResettableTimer::run, this);
        } else {
            //cout << timestamp() + " " + "[Timer] start(): worker already running" << endl;
        }
    }

    void reset() {
        //cout << timestamp() + " " + "[Timer] reset() called" << endl;
        bool call_notify = false;
        {
        lock_guard<mutex> lock(mtx_);
        if (!stop_) {
            //cout << timestamp() + " " + "[Timer] reset(): active_=true reset_=true" << endl;
            active_ = true;
            reset_  = true;
            call_notify = true;
        } else {
            //cout << timestamp() + " " + "[Timer] reset(): ignored because stop_==true" << endl;
        }
        }

        if (call_notify) cv_.notify_one();
    }

    void reset(chrono::milliseconds new_duration) {
        //cout << timestamp() + " " + "[Timer] reset(new_duration) called" << endl;

        lock_guard<mutex> lock(mtx_);
        if (!stop_) {
            //cout << timestamp() + " " + string("[Timer] reset(): new duration=") + to_string(new_duration.count()) + " active_=true reset_=true" << endl;

            duration_ = new_duration;
            active_   = true;
            reset_    = true;
            cv_.notify_one();
        } else {
            //cout << timestamp() + " " + "[Timer] reset(new_duration): ignored because stop_==true" << endl;
        }
    }

    bool is_running() const {
        lock_guard<mutex> lock(mtx_);

        bool running = (active_ && !stop_);

        //cout << timestamp() + " " + string("[Timer] is_running(): returning ") + (running ? "true" : "false") + " (active_=" + string(active_ ? "true" : "false") +
            // " stop_="   + string(stop_   ? "true" : "false") + ")" << endl;

        return running;
    }

    void stop() {
        //cout << timestamp() + " " + "[Timer] stop() called" << endl;

        {
            lock_guard<mutex> lock(mtx_);
            //cout << timestamp() + " " + string("[Timer] stop(): setting stop_=true active_=false reset_=false") << endl;

            stop_   = true;
            active_ = false;
            reset_  = false;
        }

        cv_.notify_one();
        //cout << timestamp() + " " + "[Timer] stop(): cv_.notify_one() invoked" << endl;

        if (worker_.joinable()) {
            //cout << timestamp() + " " + "[Timer] stop(): joining worker thread" << endl;
            worker_.join();
            //cout << timestamp() + " " + "[Timer] stop(): worker joined" << endl;
        }
    }

private:

    string timestamp() const {
        auto now = system_clock::now();
        auto itt = system_clock::to_time_t(now);
        auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;

        stringstream ss;
        ss << put_time(localtime(&itt), "%Y-%m-%d %H:%M:%S");
        ss << '.' << setfill('0') << setw(3) << ms.count();
        return ss.str();
    }

    void run() {
        //cout << timestamp() + " " + "[Timer] Worker thread started" << endl;

        unique_lock<mutex> lock(mtx_);

        while (!stop_) {
            //cout << timestamp() + " " + string("[Timer] run(): loop top (active_=") +
                // (active_ ? "true" : "false") +
                // " stop_=" + (stop_ ? "true" : "false") +
                // " reset_=" + (reset_ ? "true" : "false") + ")" << endl;

            if (!active_) {
                //cout << timestamp() + " " + "[Timer] run(): waiting for activation" << endl;
                cv_.wait(lock, [this] { return active_ || stop_; });
                //cout << timestamp() + " " + string("[Timer] run(): wake from wait (active_=") +
                    // (active_ ? "true" : "false") + ")" << endl;
            }

            if (stop_) break;

            auto expiry = chrono::steady_clock::now() + duration_;
            //cout << timestamp() + " " + string("[Timer] run(): waiting until expiry (") +
                // to_string(duration_.count()) + " ms)" << endl;

            bool expired =
                !cv_.wait_until(lock, expiry,
                    [this] { return !active_ || stop_ || reset_; });

            //cout << timestamp() + " " + string("[Timer] run(): wait_until result expired=") +
                // (expired ? "true" : "false") +
                // " reset_=" + (reset_ ? "true" : "false") +
                // " active_=" + (active_ ? "true" : "false") << endl;

            if (stop_) break;

            if (reset_) {
                //cout << timestamp() + " " + "[Timer] run(): reset detected -> repeating cycle" << endl;
                reset_ = false;
                continue;
            }

            if (expired && active_) {
                //cout << timestamp() + " " + "[Timer] run(): timer expired, executing callback" << endl;

                active_ = false;
                lock.unlock();

                try {
                    if (callback_) {
                        callback_();
                    } else {
                        //cout << timestamp() + " " + "[Timer] run(): callback was null" << endl;
                    }
                } catch (...) {
                    //cout << timestamp() + " " + "[Timer] run(): callback threw exception" << endl;
                }

                lock.lock();
                //cout << timestamp() + " " + "[Timer] run(): callback finished, lock reacquired" << endl;
            }
        }
        //cout << timestamp() + " " + string("[Timer] Worker exiting (stop_=") +
            // (stop_ ? "true" : "false") + ")" << endl;
    }

    mutable mutex mtx_;
    condition_variable cv_;
    thread worker_;
    atomic<bool> stop_;
    bool active_;
    bool reset_;
    chrono::milliseconds duration_;
    function<void()> callback_;
};
