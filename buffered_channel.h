#pragma once

#include <condition_variable>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <type_traits>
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

    ~BufferedChannel() {
        while (size_ != 0) {
            std::destroy_at(SlotAt(head_));
            head_ = (head_ + 1) % capacity_;
            --size_;
        }
    }

    void Send(const T& value) {
        std::unique_lock lock(mutex_);
        not_full_.wait(lock, [this]() {
            return closed_ || size_ < capacity_;
        });
        if (closed_) {
            throw std::runtime_error("channel is closed");
        }
        std::construct_at(SlotAt(tail_), value);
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

        std::optional<T> value(std::move(*SlotAt(head_)));
        std::destroy_at(SlotAt(head_));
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
    using Storage = std::aligned_storage_t<sizeof(T), alignof(T)>;

    T* SlotAt(std::size_t index) {
        return reinterpret_cast<T*>(&buffer_[index]);
    }

    const std::size_t capacity_;
    std::vector<Storage> buffer_;
    std::size_t head_ = 0;
    std::size_t tail_ = 0;
    std::size_t size_ = 0;
    bool closed_ = false;
    std::mutex mutex_;
    std::condition_variable not_full_;
    std::condition_variable not_empty_;
};
