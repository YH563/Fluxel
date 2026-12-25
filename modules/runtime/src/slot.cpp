#include <runtime/runtime.hpp>

#include <utility>

namespace fluxel::runtime {

    Slot::Slot() noexcept = default;

    Slot::Slot(SlotPool* pool, SlotId id, memory::ByteSpan workspace,
               std::size_t alignment) noexcept
        : pool_(pool), id_(id), workspace_(workspace), alignment_(alignment)
    {
    }

    Slot::~Slot() { release(); }

    Slot::Slot(Slot&& other) noexcept
        : pool_(std::exchange(other.pool_, nullptr)), id_(std::exchange(other.id_, SlotId{})),
          workspace_(std::exchange(other.workspace_, memory::ByteSpan{})),
          alignment_(std::exchange(other.alignment_, 0))
    {
        // 用 exchange 清空源句柄，保证移动后源对象 valid() 为 false 且析构不重复归还。
    }

    Slot& Slot::operator=(Slot&& other) noexcept
    {
        if (this != &other) {
            // 覆盖前先归还旧槽位；自赋值直接跳过。
            release();
            pool_ = std::exchange(other.pool_, nullptr);
            id_ = std::exchange(other.id_, SlotId{});
            workspace_ = std::exchange(other.workspace_, memory::ByteSpan{});
            alignment_ = std::exchange(other.alignment_, 0);
        }
        return *this;
    }

    // pool_ 非空即持有槽位；空布局槽位同样通过 pool_ 标记有效。
    bool Slot::valid() const noexcept { return pool_ != nullptr; }

    SlotId Slot::id() const noexcept { return id_; }

    void* Slot::data() noexcept { return workspace_.data(); }

    const void* Slot::data() const noexcept { return workspace_.data(); }

    memory::ByteSpan Slot::bytes() noexcept { return workspace_; }

    memory::ConstByteSpan Slot::bytes() const noexcept { return workspace_; }

    std::size_t Slot::size() const noexcept { return workspace_.size(); }

    std::size_t Slot::alignment() const noexcept { return alignment_; }

    void Slot::release() noexcept
    {
        if (pool_ == nullptr) {
            return;
        }
        // 先清空本地字段再归还池，确保 release 后句柄不会保留指向旧槽位的数据。
        SlotPool* pool = std::exchange(pool_, nullptr);
        const SlotId id = std::exchange(id_, SlotId{});
        workspace_ = memory::ByteSpan{};
        alignment_ = 0;
        pool->release_slot(id);
    }

} // namespace fluxel::runtime
