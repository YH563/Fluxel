#include <execution/execution.hpp>

#include <span>
#include <string>
#include <utility>

namespace fluxel::execution {

    namespace {

        // 判断两个句柄是否指向同一池内同一物理槽位；不依赖数据地址，空布局槽位同样有效。
        bool same_physical_slot(const Slot& lhs, const Slot& rhs)
        {
            if (!lhs.valid() || !rhs.valid()) {
                return false;
            }
            return &lhs.layout() == &rhs.layout() && lhs.class_id() == rhs.class_id() &&
                   lhs.id() == rhs.id();
        }

        // 校验端口绑定按 port_index 0..N-1 稠密有序且每个槽位有效。
        void validate_port_bindings(std::span<const JobPortBinding> bindings, const char* kind)
        {
            for (std::size_t i = 0; i < bindings.size(); ++i) {
                if (bindings[i].port_index != static_cast<PortIndex>(i)) {
                    throw common::Error(std::string("Job: ") + kind +
                                        " port bindings must be dense and ordered from 0");
                }
                if (!bindings[i].slot.valid()) {
                    throw common::Error(std::string("Job: ") + kind + " port " + std::to_string(i) +
                                        " has an invalid slot");
                }
            }
        }

        // 统一校验输入/输出/workspace 的端口规则与槽位重叠规则（v1 禁 in-place）。
        void validate_bindings(std::span<const JobPortBinding> inputs,
                               std::span<const JobPortBinding> outputs, const Slot& workspace)
        {
            validate_port_bindings(inputs, "input");
            validate_port_bindings(outputs, "output");

            // 输出槽位是单写者目标，互相之间不得重复，也不得与输入/workspace 重叠。
            for (std::size_t i = 0; i < outputs.size(); ++i) {
                for (std::size_t j = 0; j < i; ++j) {
                    if (same_physical_slot(outputs[i].slot, outputs[j].slot)) {
                        throw common::Error("Job: duplicate output slot binding");
                    }
                }
                for (const JobPortBinding& input_binding : inputs) {
                    if (same_physical_slot(outputs[i].slot, input_binding.slot)) {
                        throw common::Error(
                            "Job: output slot overlaps input slot; in-place is not allowed");
                    }
                }
                if (same_physical_slot(outputs[i].slot, workspace)) {
                    throw common::Error("Job: output slot overlaps workspace slot");
                }
            }

            // workspace 是可写私有区，不得与任何输入槽位重叠。
            if (workspace.valid()) {
                for (const JobPortBinding& input_binding : inputs) {
                    if (same_physical_slot(workspace, input_binding.slot)) {
                        throw common::Error("Job: workspace slot overlaps input slot");
                    }
                }
            }
        }

    } // namespace

    Job::Job() noexcept = default;

    Job::Job(JobId id, JobKey key, std::uint64_t node_id, std::vector<JobPortBinding> inputs,
             std::vector<JobPortBinding> outputs, Slot workspace,
             std::chrono::steady_clock::time_point enqueued_at)
        : id_(id), key_(key), node_id_(node_id), inputs_(std::move(inputs)),
          outputs_(std::move(outputs)), workspace_(std::move(workspace))
    {
        if (!id_.valid()) {
            throw common::Error("Job: JobId must be valid");
        }
        validate_bindings(inputs_, outputs_, workspace_);
        timing_.enqueued = enqueued_at;
    }

    Job::~Job() = default;

    void Job::reset(JobId id, JobKey key, std::uint64_t node_id,
                    std::span<const JobPortBinding> inputs, std::span<const JobPortBinding> outputs,
                    Slot workspace, std::chrono::steady_clock::time_point enqueued_at)
    {
        if (!id.valid()) {
            throw common::Error("Job: JobId must be valid");
        }
        validate_bindings(inputs, outputs, workspace);

        // 先清空旧绑定释放旧槽位引用，再原地复制新绑定（clear + reserve 保留 vector 容量）。
        inputs_.clear();
        outputs_.clear();
        inputs_.reserve(inputs.size());
        outputs_.reserve(outputs.size());
        for (const JobPortBinding& binding : inputs) {
            inputs_.push_back(JobPortBinding{binding.port_index, binding.slot});
        }
        for (const JobPortBinding& binding : outputs) {
            outputs_.push_back(JobPortBinding{binding.port_index, binding.slot});
        }
        workspace_ = std::move(workspace);
        id_ = id;
        key_ = key;
        node_id_ = node_id;
        state_ = JobState::Queued;
        timing_ = JobTiming{};
        timing_.enqueued = enqueued_at;
        error_.clear();
    }

    void Job::clear() noexcept
    {
        // 释放全部槽位引用，但保留 vector/string 容量供下次复用。
        inputs_.clear();
        outputs_.clear();
        workspace_.release();
        error_.clear();
        id_ = JobId{};
        key_ = JobKey{};
        node_id_ = 0;
        state_ = JobState::Queued;
        timing_ = JobTiming{};
    }

    JobId Job::id() const noexcept { return id_; }

    JobKey Job::key() const noexcept { return key_; }

    std::uint64_t Job::node_id() const noexcept { return node_id_; }

    JobState Job::state() const noexcept { return state_; }

    std::span<const JobPortBinding> Job::inputs() const noexcept
    {
        return std::span<const JobPortBinding>(inputs_.data(), inputs_.size());
    }

    std::span<const JobPortBinding> Job::outputs() const noexcept
    {
        return std::span<const JobPortBinding>(outputs_.data(), outputs_.size());
    }

    const JobPortBinding* Job::input(PortIndex port) const noexcept
    {
        return static_cast<std::size_t>(port) < inputs_.size() ? &inputs_[port] : nullptr;
    }

    const JobPortBinding* Job::output(PortIndex port) const noexcept
    {
        return static_cast<std::size_t>(port) < outputs_.size() ? &outputs_[port] : nullptr;
    }

    const Slot& Job::workspace() const noexcept { return workspace_; }

    const JobTiming& Job::timing() const noexcept { return timing_; }

    const std::string& Job::error() const noexcept { return error_; }

    void Job::mark_running(std::chrono::steady_clock::time_point dispatched_at)
    {
        if (state_ != JobState::Queued) {
            throw common::Error("Job::mark_running: job is not in Queued state");
        }
        state_ = JobState::Running;
        timing_.dispatched = dispatched_at;
    }

    void Job::mark_completed(std::chrono::steady_clock::time_point started_at,
                             std::chrono::steady_clock::time_point completed_at)
    {
        if (state_ != JobState::Running) {
            throw common::Error("Job::mark_completed: job is not in Running state");
        }
        state_ = JobState::Completed;
        timing_.started = started_at;
        timing_.completed = completed_at;
    }

    void Job::mark_failed(std::string error, std::chrono::steady_clock::time_point started_at,
                          std::chrono::steady_clock::time_point completed_at)
    {
        if (state_ != JobState::Running) {
            throw common::Error("Job::mark_failed: job is not in Running state");
        }
        state_ = JobState::Failed;
        error_ = std::move(error);
        timing_.started = started_at;
        timing_.completed = completed_at;
    }

    void Job::mark_dropped(std::string reason, std::chrono::steady_clock::time_point dropped_at)
    {
        if (state_ != JobState::Queued) {
            throw common::Error("Job::mark_dropped: job is not in Queued state");
        }
        state_ = JobState::Dropped;
        error_ = std::move(reason);
        timing_.completed = dropped_at;
    }

} // namespace fluxel::execution
