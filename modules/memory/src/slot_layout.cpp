#include "memory/detail/memory_math.hpp"
#include "memory/detail/memory_state.hpp"
#include "memory/memory.hpp"
#include <cstddef>

#include <algorithm>
#include <string_view>
#include <utility>

namespace fluxel::memory {

    namespace {

        // 校验单个 buffer 的名称、大小与对齐，并拒绝重复名称。
        // Validate a single buffer's name, size, and alignment, and reject duplicate names.
        void validate_buffer_spec(const BufferSpec& spec, std::span<const BufferSpec> previous)
        {
            if (spec.name.empty()) {
                throw common::Error("SlotLayout buffer name must not be empty");
            }
            if (spec.bytes == 0) {
                throw common::Error("SlotLayout buffer '" + spec.name + "' must have bytes > 0");
            }
            if (!detail::is_power_of_two(spec.alignment)) {
                throw common::Error("SlotLayout buffer '" + spec.name +
                                    "' alignment must be a non-zero power of two");
            }
            for (const BufferSpec& prior : previous) {
                if (prior.name == spec.name) {
                    throw common::Error("SlotLayout contains duplicate buffer name '" + spec.name +
                                        "'");
                }
            }
        }

        // 整块 storage 必须覆盖布局总大小并按最大对齐对齐，偏移对齐由构造期排布保证。
        // Whole-block storage must cover the total layout size and be aligned to the maximum
        // alignment; offset alignment is guaranteed by construction-time placement.
        void validate_storage(ConstByteSpan storage, std::size_t required_bytes,
                              std::size_t max_alignment)
        {
            if (storage.size() < required_bytes) {
                throw common::Error(
                    "SlotLayout view: storage is smaller than required layout bytes");
            }
            if (!storage.empty() && max_alignment > 1 &&
                reinterpret_cast<std::uintptr_t>(storage.data()) % max_alignment != 0) {
                throw common::Error(
                    "SlotLayout view: storage is not aligned to layout max alignment");
            }
        }

    } // namespace

    SlotLayout::SlotLayout() : state_(std::make_unique<detail::SlotLayoutState>()) {}

    SlotLayout::SlotLayout(std::vector<BufferSpec> buffers)
        : state_(std::make_unique<detail::SlotLayoutState>())
    {
        state_->buffers = std::move(buffers);
        state_->offsets.reserve(state_->buffers.size());
        std::size_t offset = 0;
        std::size_t max_alignment = 1;

        // 逐个按各自 alignment 排布；最终总大小再对齐到最大 alignment。
        // Place each buffer according to its own alignment; align the final total size to the
        // maximum alignment.
        for (std::size_t i = 0; i < state_->buffers.size(); ++i) {
            const BufferSpec& spec = state_->buffers[i];
            validate_buffer_spec(spec, std::span<const BufferSpec>(state_->buffers.data(), i));
            offset = detail::checked_align_up(offset, spec.alignment);
            state_->offsets.push_back(offset);
            offset = detail::checked_add(offset, spec.bytes);
            max_alignment = std::max(max_alignment, spec.alignment);
        }

        state_->max_alignment = max_alignment;
        state_->required_bytes = detail::checked_align_up(offset, max_alignment);
    }

    SlotLayout::~SlotLayout() = default;

    // 拷贝时深拷贝状态；空 state 保留空，所有读取接口按空布局处理。
    // Copies deep-copy the state; an empty state stays empty and all readers treat it as an empty
    // layout.
    SlotLayout::SlotLayout(const SlotLayout& other)
        : state_(other.state_ ? std::make_unique<detail::SlotLayoutState>(*other.state_) : nullptr)
    {
    }

    SlotLayout& SlotLayout::operator=(const SlotLayout& other)
    {
        if (this != &other) {
            state_ =
                other.state_ ? std::make_unique<detail::SlotLayoutState>(*other.state_) : nullptr;
        }
        return *this;
    }

    SlotLayout::SlotLayout(SlotLayout&& other) noexcept = default;
    SlotLayout& SlotLayout::operator=(SlotLayout&& other) noexcept = default;

    std::span<const BufferSpec> SlotLayout::buffers() const noexcept
    {
        return state_ ? std::span<const BufferSpec>(state_->buffers)
                      : std::span<const BufferSpec>();
    }

    std::size_t SlotLayout::buffer_count() const noexcept
    {
        return state_ ? state_->buffers.size() : 0;
    }

    std::size_t SlotLayout::required_bytes() const noexcept
    {
        return state_ ? state_->required_bytes : 0;
    }

    std::size_t SlotLayout::max_alignment() const noexcept
    {
        return state_ ? state_->max_alignment : 1;
    }

    std::optional<std::size_t> SlotLayout::index_of(std::string_view name) const noexcept
    {
        // 移动后的空 state 与空布局都返回未找到。
        // Both a moved-from empty state and an empty layout return not-found.
        if (!state_) {
            return std::nullopt;
        }
        auto it = std::ranges::find_if(
            state_->buffers, [&name](const BufferSpec& buff) { return buff.name == name; });
        if (it == state_->buffers.end()) {
            return std::nullopt;
        }
        return it - state_->buffers.begin();
    }

    std::size_t SlotLayout::offset_of(std::size_t index) const
    {
        if (!state_ || index >= state_->offsets.size()) {
            throw common::Error("SlotLayout buffer index out of range");
        }
        return state_->offsets[index];
    }

    std::size_t SlotLayout::offset_of(std::string_view name) const
    {
        const std::optional<std::size_t> index = index_of(name);
        if (!index.has_value()) {
            throw common::Error("SlotLayout buffer not found: " + std::string(name));
        }
        return offset_of(*index);
    }

    ByteSpan SlotLayout::view(ByteSpan storage, std::size_t index) const
    {
        // 复用 const 版本的校验和切片，再安全地转回可写视图。
        // Reuse validation and slicing from the const overload, then safely convert back to a
        // writable view.
        const ConstByteSpan const_storage = storage;
        const ConstByteSpan result = view(const_storage, index);
        return ByteSpan(const_cast<std::byte*>(result.data()), result.size());
    }

    ConstByteSpan SlotLayout::view(ConstByteSpan storage, std::size_t index) const
    {
        if (!state_ || index >= state_->buffers.size()) {
            throw common::Error("SlotLayout view: buffer index out of range");
        }
        // 所有 view 先校验整块 storage，再按构造期计算的偏移和大小切片。
        // All view overloads validate whole-block storage first, then slice using offsets and sizes
        // computed at construction.
        validate_storage(storage, state_->required_bytes, state_->max_alignment);
        return storage.subspan(state_->offsets[index], state_->buffers[index].bytes);
    }

    ByteSpan SlotLayout::view(ByteSpan storage, std::string_view name) const
    {
        const std::optional<std::size_t> index = index_of(name);
        if (!index.has_value()) {
            throw common::Error("SlotLayout view: buffer not found: " + std::string(name));
        }
        return view(storage, *index);
    }

    ConstByteSpan SlotLayout::view(ConstByteSpan storage, std::string_view name) const
    {
        const std::optional<std::size_t> index = index_of(name);
        if (!index.has_value()) {
            throw common::Error("SlotLayout view: buffer not found: " + std::string(name));
        }
        return view(storage, *index);
    }

} // namespace fluxel::memory
