#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <string>
#include <thread>
#include <utility>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

// The HTTP response owns the producer. On a disconnected consumer, release
// backpressure before joining; no producer can outlive the response's server.
class CrispasrResponseProducer {
public:
    explicit CrispasrResponseProducer(std::function<void()> cancel) : cancel_(std::move(cancel)) {}
    ~CrispasrResponseProducer() {
        if (worker.joinable()) {
            cancel_();
            worker.join();
        }
    }
    std::thread worker;

private:
    std::function<void()> cancel_;
};

class CrispasrOwnerDrain {
public:
    bool configure(const char* generation) {
#ifdef _WIN32
        if (!generation)
            return false;
        std::string nonce(generation);
        if (nonce.size() != 32 || nonce.find_first_not_of("0123456789abcdef") != std::string::npos)
            return false;
        pipe_ = GetStdHandle(STD_INPUT_HANDLE);
        DWORD available = 0;
        if (GetFileType(pipe_) != FILE_TYPE_PIPE || !PeekNamedPipe(pipe_, nullptr, 0, nullptr, &available, nullptr))
            return false;
        frame_ = "DRAIN/1 " + std::to_string(GetCurrentProcessId()) + " " + nonce + "\n";
        return true;
#else
        (void) generation;
        return false;
#endif
    }

    bool draining() const { return draining_.load(); }

    template<class Server>
    void watch(Server& server) {
#ifdef _WIN32
        reader_ = std::thread([this, &server] {
            std::string received;
            while (!finished_.load()) {
                DWORD available = 0;
                if (!PeekNamedPipe(pipe_, nullptr, 0, nullptr, &available, nullptr))
                    return; // Closing the parent or losing the channel grants no authority.
                if (available) {
                    char buffer[96];
                    DWORD size = 0;
                    if (available > sizeof(buffer) || !ReadFile(pipe_, buffer, available, &size, nullptr))
                        return;
                    received.append(buffer, size);
                    if (frame_.compare(0, received.size(), received) != 0)
                        return;
                    if (received == frame_) {
                        draining_ = true;
                        server.stop(); // The bound listener closes; httplib joins its request pool.
                        return;
                    }
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
        });
#else
        (void) server;
#endif
    }

    ~CrispasrOwnerDrain() {
        finished_ = true;
        if (reader_.joinable())
            reader_.join();
    }

private:
    std::atomic<bool> draining_{false};
    std::atomic<bool> finished_{false};
    std::thread reader_;
#ifdef _WIN32
    HANDLE pipe_ = INVALID_HANDLE_VALUE;
    std::string frame_;
#endif
};
