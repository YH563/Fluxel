#pragma once

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace fluxel::common {

    /**
     * @brief Fluxel 公共异常类型；所有显式校验/资源错误统一抛出该异常。
     */
    class Error : public std::runtime_error
    {
    public:
        /**
         * @brief 构造带消息的 Fluxel 错误。
         * @param message 错误描述。
         */
        explicit Error(const std::string& message);
    };

    /** @brief 有界队列满时的溢出策略。 */
    enum class DropPolicy : std::uint8_t
    {
        Block,      ///< 阻塞提交线程，直到有空位或队列关闭。
        DropNewest, ///< 拒绝新到的条目。
        DropOldest  ///< 淘汰最旧的已入队条目，接受新条目。
    };

    /**
     * @brief 固定容量环形缓冲（无同步、无溢出策略的纯容器）。
     *
     * 构造期一次性预分配 capacity 个元素槽位；T 需可默认构造、可移动赋值且
     * 移动赋值不抛。push_back/pop_front 在满/空时返回 false，不进行覆盖或丢弃。
     * 不持有锁和条件变量，供 BoundedQueue 或流式环形缓冲区复用。
     */
    template <typename T> class RingBuffer
    {
        static_assert(std::is_default_constructible_v<T>,
                      "RingBuffer<T> requires default-constructible T");
        static_assert(std::is_nothrow_move_assignable_v<T>,
                      "RingBuffer<T> requires nothrow move-assignable T");

    public:
        /**
         * @brief 构造固定容量环形缓冲。
         * @param capacity 槽位数量，必须 > 0。
         * @throws Error capacity 为 0 或容量/元素大小溢出。
         */
        explicit RingBuffer(std::size_t capacity) : ring_(validated_capacity(capacity)) {}

        /** @brief 销毁环形缓冲；剩余元素随存储析构。 */
        ~RingBuffer() = default;

        /** @brief 禁止拷贝：环形缓冲独占存储与游标。 */
        RingBuffer(const RingBuffer&) = delete;
        RingBuffer& operator=(const RingBuffer&) = delete;
        /** @brief 禁止移动：游标与存储绑定，地址需稳定。 */
        RingBuffer(RingBuffer&&) = delete;
        RingBuffer& operator=(RingBuffer&&) = delete;

        /** @brief 返回容量。 */
        std::size_t capacity() const noexcept { return ring_.size(); }
        /** @brief 返回当前元素数量。 */
        std::size_t size() const noexcept { return count_; }
        /** @brief 是否为空。 */
        bool empty() const noexcept { return count_ == 0; }
        /** @brief 是否已满。 */
        bool full() const noexcept { return count_ == ring_.size(); }

        /**
         * @brief 从队尾压入一个元素。
         * @param item 待入队元素；成功时移走。
         * @return 成功返回 true；已满返回 false 且不移动 item。
         */
        bool push_back(T&& item) noexcept
        {
            if (full()) {
                return false;
            }
            ring_[tail_] = std::move(item);
            tail_ = (tail_ + 1) % ring_.size();
            ++count_;
            return true;
        }

        /**
         * @brief 弹出队头元素。
         * @param out 成功时接收移出的元素。
         * @return 成功返回 true；为空返回 false。
         */
        bool pop_front(T& out) noexcept
        {
            if (empty()) {
                return false;
            }
            out = std::move(ring_[head_]);
            head_ = (head_ + 1) % ring_.size();
            --count_;
            return true;
        }

        /** @brief 返回队头元素引用；空队列时行为未定义。 */
        T& front() noexcept { return ring_[head_]; }
        /** @brief 返回队头只读引用；空队列时行为未定义。 */
        const T& front() const noexcept { return ring_[head_]; }

        /** @brief 清空所有元素（保留容量与槽位）。 */
        void clear() noexcept
        {
            for (std::size_t i = 0; i < count_; ++i) {
                ring_[(head_ + i) % ring_.size()] = T{};
            }
            head_ = 0;
            tail_ = 0;
            count_ = 0;
        }

    private:
        static std::size_t validated_capacity(std::size_t capacity)
        {
            if (capacity == 0) {
                throw Error("RingBuffer: capacity must be > 0");
            }
            if (capacity > std::numeric_limits<std::size_t>::max() / sizeof(T)) {
                throw Error("RingBuffer: capacity overflow");
            }
            return capacity;
        }

        std::vector<T> ring_;   ///< 固定容量存储，构造期一次分配。
        std::size_t head_ = 0;  ///< 队头下标。
        std::size_t tail_ = 0;  ///< 队尾下标（下一个写入位置）。
        std::size_t count_ = 0; ///< 当前元素数量。
    };

    /** @brief 通用有界队列的入队结果。 */
    template <typename T> struct BoundedQueuePushOutcome
    {
        bool accepted = false;           ///< 新条目是否成功进入队列。
        bool evicted = false;            ///< 是否淘汰了旧条目（仅 DropOldest）。
        std::optional<T> evicted_item{}; ///< evicted 为 true 时保存被淘汰的旧条目。
    };

    /** @brief 通用有界队列的统计快照。 */
    struct BoundedQueueStats
    {
        std::size_t capacity = 0;         ///< 队列容量上限。
        std::size_t depth = 0;            ///< 当前队列深度。
        std::size_t peak_depth = 0;       ///< 历史峰值深度。
        std::uint64_t total_pushes = 0;   ///< 成功进入队列的次数。
        std::uint64_t total_pops = 0;     ///< 出队次数。
        std::uint64_t dropped_newest = 0; ///< DropNewest 拒绝新条目的次数。
        std::uint64_t dropped_oldest = 0; ///< DropOldest 淘汰旧条目的次数。
        std::uint64_t blocked_pushes = 0; ///< Block 策略下实际进入等待的提交次数。
        std::uint64_t total_wait_ns = 0; ///< 条目从入队到出队的累计等待时间（纳秒）。
        std::uint64_t max_wait_ns = 0; ///< 单条目最大等待时间（纳秒）。
    };

    /**
     * @brief 多生产者单消费者有界 FIFO 队列模板。
     *
     * 基于固定容量 RingBuffer 与互斥量/条件变量实现；构造期预分配，稳态不产生
     * 堆分配。语义与 DropPolicy 一致：Block 在 push/push_for 时阻塞提交线程；
     * DropNewest 拒绝新条目；DropOldest 淘汰队头最旧条目并通过
     * BoundedQueuePushOutcome::evicted_item 交还调用方。
     *
     * 若元素类型 T 具有可赋值的 `enqueued_at`（steady_clock::time_point）字段，
     * 条目真正入队时会被自动打点；等待时间由队列内部的条目时间戳计算。
     * 被拒绝时入参保持原样，被接受/淘汰时移走入参。
     */
    template <typename T> class BoundedQueue
    {
        static_assert(std::is_default_constructible_v<T>,
                      "BoundedQueue<T> requires default-constructible T");
        static_assert(std::is_nothrow_move_assignable_v<T>,
                      "BoundedQueue<T> requires nothrow move-assignable T");

    public:
        /**
         * @brief 构造固定容量的有界队列。
         * @param capacity 容量上限，必须 > 0。
         * @param policy 队列满时的溢出策略。
         * @throws Error capacity 为 0 或容量/元素大小溢出。
         */
        BoundedQueue(std::size_t capacity, DropPolicy policy) : policy_(policy), ring_(capacity)
        {
            stats_.capacity = capacity;
        }

        /** @brief 销毁队列；剩余元素析构释放其资源。 */
        ~BoundedQueue() = default;

        BoundedQueue(const BoundedQueue&) = delete;
        BoundedQueue& operator=(const BoundedQueue&) = delete;
        BoundedQueue(BoundedQueue&&) = delete;
        BoundedQueue& operator=(BoundedQueue&&) = delete;

        /** @brief 按策略入队；Block 策略下队列满时可能阻塞当前线程。 */
        BoundedQueuePushOutcome<T> push(T&& item)
        {
            BoundedQueuePushOutcome<T> outcome;
            bool notify_consumer = false;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                if (closed_) {
                    return outcome;
                }
                if (policy_ == DropPolicy::Block && ring_.full()) {
                    ++stats_.blocked_pushes;
                    not_full_.wait(lock, [this] { return closed_ || !ring_.full(); });
                    if (closed_) {
                        return outcome;
                    }
                }
                outcome = enqueue_locked(std::move(item));
                notify_consumer = outcome.accepted;
            }
            if (notify_consumer) {
                not_empty_.notify_one();
            }
            return outcome;
        }

        /** @brief 非阻塞入队：即使 policy==Block，队列满也立即返回拒绝。 */
        BoundedQueuePushOutcome<T> try_push(T&& item)
        {
            BoundedQueuePushOutcome<T> outcome;
            bool notify_consumer = false;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (closed_) {
                    return outcome;
                }
                if (policy_ == DropPolicy::Block && ring_.full()) {
                    return outcome;
                }
                outcome = enqueue_locked(std::move(item));
                notify_consumer = outcome.accepted;
            }
            if (notify_consumer) {
                not_empty_.notify_one();
            }
            return outcome;
        }

        /** @brief Block 策略带超时的入队；DropNewest/DropOldest 行为与 push 相同且不等待。 */
        BoundedQueuePushOutcome<T> push_for(T&& item, std::chrono::steady_clock::duration timeout)
        {
            BoundedQueuePushOutcome<T> outcome;
            bool notify_consumer = false;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                if (closed_) {
                    return outcome;
                }
                if (policy_ == DropPolicy::Block && ring_.full()) {
                    ++stats_.blocked_pushes;
                    const bool ready = not_full_.wait_for(
                        lock, timeout, [this] { return closed_ || !ring_.full(); });
                    if (!ready || closed_) {
                        return outcome;
                    }
                }
                outcome = enqueue_locked(std::move(item));
                notify_consumer = outcome.accepted;
            }
            if (notify_consumer) {
                not_empty_.notify_one();
            }
            return outcome;
        }

        /** @brief 非阻塞出队；队列为空返回 false。 */
        bool try_pop(T& out) noexcept
        {
            bool popped = false;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (ring_.empty()) {
                    return false;
                }
                pop_locked(out);
                popped = true;
            }
            if (popped && policy_ == DropPolicy::Block) {
                not_full_.notify_one();
            }
            return popped;
        }

        /** @brief 等待出队；队列关闭且排空后返回 false。 */
        bool pop_for(T& out, std::chrono::steady_clock::duration timeout)
        {
            T temp{};
            bool popped = false;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                const bool ready = not_empty_.wait_for(
                    lock, timeout, [this] { return !ring_.empty() || closed_; });
                if (!ready || ring_.empty()) {
                    return false;
                }
                pop_locked(temp);
                popped = true;
            }
            out = std::move(temp);
            if (popped && policy_ == DropPolicy::Block) {
                not_full_.notify_one();
            }
            return true;
        }

        /** @brief 关闭队列：拒绝后续入队，唤醒所有等待者；已入队条目仍可排空。 */
        void close() noexcept
        {
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (closed_) {
                    return;
                }
                closed_ = true;
            }
            not_empty_.notify_all();
            not_full_.notify_all();
        }

        /** @brief 返回统计快照。 */
        BoundedQueueStats stats() const noexcept
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return stats_;
        }

        /** @brief 返回当前队列深度。 */
        std::size_t size() const noexcept
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return ring_.size();
        }

        /** @brief 返回队列容量。 */
        std::size_t capacity() const noexcept { return ring_.capacity(); }

        /** @brief 队列是否已关闭。 */
        bool closed() const noexcept
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return closed_;
        }

    private:
        /** @brief 环形缓冲槽位：元素本体与内部入队时间戳分开保存，便于泛型统计等待时间。 */
        struct Entry
        {
            T item{};                                            ///< 队列元素。
            std::chrono::steady_clock::time_point enqueued_at{}; ///< 入队时刻。
        };

        // 若元素类型提供 enqueued_at 字段，则在真正入队时自动打点。
        template <typename U>
        static void stamp_enqueued_at(U& item, std::chrono::steady_clock::time_point now)
        {
            if constexpr (requires(U & value, std::chrono::steady_clock::time_point time) {
                              value.enqueued_at = time;
                          }) {
                item.enqueued_at = now;
            }
        }

        // 在持有 mutex_ 且确认队列未关闭时按策略入队；Block 满位由调用方提前等待。
        BoundedQueuePushOutcome<T> enqueue_locked(T&& item)
        {
            BoundedQueuePushOutcome<T> outcome;
            if (ring_.full()) {
                switch (policy_) {
                    case DropPolicy::DropNewest:
                        ++stats_.dropped_newest;
                        return outcome;
                    case DropPolicy::DropOldest: {
                        Entry evicted;
                        if (ring_.pop_front(evicted)) {
                            outcome.evicted = true;
                            outcome.evicted_item = std::move(evicted.item);
                            ++stats_.dropped_oldest;
                        }
                        break;
                    }
                    case DropPolicy::Block:
                        // 调用方应在等待到空位后再入队；防御性拒绝。
                        return outcome;
                }
            }

            const auto now = std::chrono::steady_clock::now();
            stamp_enqueued_at(item, now);
            Entry entry;
            entry.item = std::move(item);
            entry.enqueued_at = now;
            if (!ring_.push_back(std::move(entry))) {
                return outcome;
            }
            ++stats_.total_pushes;
            stats_.depth = ring_.size();
            stats_.peak_depth = std::max(stats_.peak_depth, stats_.depth);
            outcome.accepted = true;
            return outcome;
        }

        // 在持有 mutex_ 且队列非空时弹出队头，并累计条目等待时间。
        void pop_locked(T& out)
        {
            Entry entry;
            if (!ring_.pop_front(entry)) {
                return;
            }
            out = std::move(entry.item);
            stats_.depth = ring_.size();
            ++stats_.total_pops;

            const auto now = std::chrono::steady_clock::now();
            const auto wait = now - entry.enqueued_at;
            const auto wait_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(wait).count();
            if (wait_ns > 0) {
                const auto value = static_cast<std::uint64_t>(wait_ns);
                stats_.total_wait_ns += value;
                stats_.max_wait_ns = std::max(stats_.max_wait_ns, value);
            }
        }

        DropPolicy policy_ = DropPolicy::Block; ///< 溢出策略；构造后不变。
        RingBuffer<Entry> ring_;                ///< 固定容量环形存储。
        mutable std::mutex mutex_;              ///< 保护队列状态与统计。
        std::condition_variable not_empty_;     ///< 消费者等待队列非空。
        std::condition_variable not_full_;      ///< Block 生产者等待队列有空位。
        bool closed_ = false;                   ///< 是否已关闭。
        BoundedQueueStats stats_{};             ///< 统计快照。
    };

} // namespace fluxel::common
