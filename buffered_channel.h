#pragma once

#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <vector>

template <class T>
class BufferedChannel {
public:
    explicit BufferedChannel(int size) : capacity_(size > 0 ? static_cast<std::size_t>(size) : 0) {
        if (size <= 0) {
            throw std::invalid_argument("buffer size must be positive");
        }
        buffer_.resize(capacity_);
    }

    void Send(const T& value) {
        std::unique_lock lock(mutex_);
        not_full_.wait(lock, [this]() {
            return closed_ || size_ < capacity_;
        });
        if (closed_) {
            throw std::runtime_error("channel is closed");
        }
        buffer_[tail_] = value;
        tail_ = (tail_ + 1) % capacity_;
        ++size_;
        lock.unlock();
        not_empty_.notify_one();
    }

    std::optional<T> Recv() {
        std::unique_lock lock(mutex_);
        not_empty_.wait(lock, [this]() {
            return closed_ || size_ != 0;
        });
        if (size_ == 0) {
            return std::nullopt;
        }

        std::optional<T> value(std::move(buffer_[head_]));
        buffer_[head_].reset();
        head_ = (head_ + 1) % capacity_;
        --size_;
        lock.unlock();
        not_full_.notify_one();
        return value;
    }

    void Close() {
        std::unique_lock lock(mutex_);
        closed_ = true;
        lock.unlock();
        not_full_.notify_all();
        not_empty_.notify_all();
    }

private:
    const std::size_t capacity_;
    std::vector<std::optional<T>> buffer_;
    std::size_t head_ = 0;
    std::size_t tail_ = 0;
    std::size_t size_ = 0;
    bool closed_ = false;
    std::mutex mutex_;
    std::condition_variable not_full_;
    std::condition_variable not_empty_;
};
