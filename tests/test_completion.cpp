#include <gtest/gtest.h>

#include <execution/execution.hpp>

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

    using namespace fluxel::execution;

    CompletionResult make_result(CompletionStatus status, std::string error,
                                 std::chrono::steady_clock::time_point started,
                                 std::chrono::steady_clock::time_point completed)
    {
        CompletionResult result;
        result.status = status;
        result.error = std::move(error);
        result.started = started;
        result.completed = completed;
        return result;
    }

    TEST(CompletionTest, StartsPendingAndFiresOnceOnSuccess)
    {
        Completion completion;
        EXPECT_FALSE(completion.fired());

        const auto t0 = std::chrono::steady_clock::now();
        const auto t1 = t0 + std::chrono::milliseconds(2);
        EXPECT_TRUE(completion.fire(make_result(CompletionStatus::Success, "", t0, t1)));
        EXPECT_TRUE(completion.fired());
        EXPECT_EQ(completion.result().status, CompletionStatus::Success);
        EXPECT_TRUE(completion.result().error.empty());
        EXPECT_EQ(completion.result().started, t0);
        EXPECT_EQ(completion.result().completed, t1);

        // 重复 fire 被忽略，不覆盖已写入的结果。
        EXPECT_FALSE(
            completion.fire(make_result(CompletionStatus::Failed, "late failure", t0, t1)));
        EXPECT_TRUE(completion.fired());
        EXPECT_EQ(completion.result().status, CompletionStatus::Success);
        EXPECT_TRUE(completion.result().error.empty());
    }

    TEST(CompletionTest, FailedResultCarriesErrorAndResetClears)
    {
        Completion completion;
        const auto t0 = std::chrono::steady_clock::now();
        const auto t1 = t0 + std::chrono::milliseconds(1);
        EXPECT_TRUE(completion.fire(make_result(CompletionStatus::Failed, "boom", t0, t1)));
        EXPECT_TRUE(completion.fired());
        EXPECT_EQ(completion.result().status, CompletionStatus::Failed);
        EXPECT_EQ(completion.result().error, "boom");
        EXPECT_EQ(completion.result().started, t0);
        EXPECT_EQ(completion.result().completed, t1);

        completion.reset();
        EXPECT_FALSE(completion.fired());

        // 复位后可再次触发，旧时间戳/错误不残留。
        const auto t2 = t1 + std::chrono::milliseconds(1);
        const auto t3 = t2 + std::chrono::milliseconds(1);
        EXPECT_TRUE(completion.fire(make_result(CompletionStatus::Success, "", t2, t3)));
        EXPECT_TRUE(completion.fired());
        EXPECT_EQ(completion.result().status, CompletionStatus::Success);
        EXPECT_TRUE(completion.result().error.empty());
        EXPECT_EQ(completion.result().started, t2);
        EXPECT_EQ(completion.result().completed, t3);

        completion.reset();
        const auto t4 = t3 + std::chrono::milliseconds(1);
        EXPECT_TRUE(completion.fire(make_result(CompletionStatus::Failed, "second", t4, t4)));
        EXPECT_EQ(completion.result().error, "second");
    }

    TEST(CompletionTest, ConcurrentFireOnlyOneWins)
    {
        Completion completion;
        constexpr int thread_count = 8;
        const auto base = std::chrono::steady_clock::now();
        std::atomic<int> winners{0};
        std::vector<std::thread> threads;
        threads.reserve(thread_count);

        for (int i = 0; i < thread_count; ++i) {
            threads.emplace_back([&completion, &winners, base, i] {
                const auto t0 = base + std::chrono::milliseconds(i);
                const auto t1 = t0 + std::chrono::milliseconds(1);
                const bool success = (i % 2 == 0);
                if (completion.fire(
                        make_result(success ? CompletionStatus::Success : CompletionStatus::Failed,
                                    success ? "" : "err" + std::to_string(i), t0, t1))) {
                    winners.fetch_add(1);
                }
            });
        }
        for (std::thread& thread : threads) {
            thread.join();
        }

        EXPECT_EQ(winners.load(), 1);
        ASSERT_TRUE(completion.fired());

        // 最终结果必须来自唯一获胜的那次 fire，且字段彼此一致。
        bool matched = false;
        const CompletionResult& result = completion.result();
        for (int i = 0; i < thread_count; ++i) {
            const auto expected_start = base + std::chrono::milliseconds(i);
            if (result.started != expected_start) {
                continue;
            }
            matched = true;
            if (i % 2 == 0) {
                EXPECT_EQ(result.status, CompletionStatus::Success);
                EXPECT_TRUE(result.error.empty());
            } else {
                EXPECT_EQ(result.status, CompletionStatus::Failed);
                EXPECT_EQ(result.error, "err" + std::to_string(i));
            }
        }
        EXPECT_TRUE(matched);
    }

    class RecordingSink final : public CompletionSink
    {
    public:
        void notify(Completion* completion) noexcept override
        {
            last = completion;
            ++count;
        }

        Completion* last = nullptr;
        int count = 0;
    };

    TEST(CompletionTest, NotifiesThroughSinkAfterFire)
    {
        Completion completion;
        RecordingSink sink;
        const auto now = std::chrono::steady_clock::now();
        ASSERT_TRUE(completion.fire(make_result(CompletionStatus::Success, "", now, now)));
        sink.notify(&completion);

        EXPECT_EQ(sink.count, 1);
        EXPECT_EQ(sink.last, &completion);
        EXPECT_TRUE(sink.last->fired());
    }

} // namespace
