#pragma once
// Hard feasibility filtering (which MUST precede economics) plus deterministic ranking.

#include <algorithm>
#include <cstdint>
#include <string>
#include <tuple>
#include <vector>

#include "nmc/authority.hpp"
#include "nmc/capability.hpp"
#include "nmc/dataset.hpp"
#include "nmc/economics.hpp"
#include "nmc/ids.hpp"
#include "nmc/operation.hpp"
#include "nmc/policy.hpp"
#include "nmc/program.hpp"
#include "nmc/target.hpp"
#include "nmc/util.hpp"

namespace nmc {

struct EligibilityReasonDetail {
  EligibilityReason reason = EligibilityReason::NONE;
  std::string detail;
  NearMemoryTargetId target{};  // the candidate this is about
};

// Inputs needed for a single candidate hard-filter.
struct HardFilterInput {
  const TargetDefinition* target = nullptr;
  const TargetRuntime* runtime = nullptr;
  const OperationSpec* op = nullptr;
  const DataEvidence* data = nullptr;
  const CapabilitySet* caps = nullptr;
  const Program* program = nullptr;
  const Policy* policy = nullptr;
  const WorkerBootId* current_worker_boot = nullptr;
  const NearMemoryTargetGeneration* current_target_generation = nullptr;
  const DataRegionDescriptor* region = nullptr;   // when the region is registered
  const DatasetDescriptor* dataset = nullptr;     // when the dataset is registered
};

// Workspace required by an operation.
inline std::uint64_t op_workspace_required(const OperationSpec& op, const Program* program = nullptr) {
  return program != nullptr ? std::max(op.workspace_bytes, program->workspace_bytes) : op.workspace_bytes;
}

// An execution estimate of 0 is not known, which is not the same as free.
inline std::uint64_t estimated_latency_ns(const TargetRuntime& rt) {
  const auto& p = rt.performance;
  // At least one execution of queueing is assumed.
  const std::uint64_t queue = saturating_mul_u64(p.latency_ns, std::max<std::uint64_t>(1, rt.current_queue_depth));
  return saturating_add_u64(saturating_add_u64(p.latency_ns, p.setup_ns), queue);
}

// Hard feasibility check. Returns empty vector if eligible; otherwise the explicit reasons.
inline std::vector<EligibilityReasonDetail> hard_filter(const HardFilterInput& in) {
  std::vector<EligibilityReasonDetail> reasons;
  if (in.target == nullptr || in.runtime == nullptr || in.op == nullptr || in.data == nullptr ||
      in.policy == nullptr || in.caps == nullptr) {
    reasons.push_back({in.data == nullptr && in.runtime != nullptr && in.caps != nullptr
                           ? EligibilityReason::DATA_STALE : EligibilityReason::TARGET_REVALIDATION_REQUIRED,
                       "missing required evidence (null input)"});
    return reasons;
  }
  const auto& runtime = *in.runtime;
  const auto& target = *in.target;

  if (runtime.lifecycle == TargetLifecycle::OFFLINE || runtime.lifecycle == TargetLifecycle::FAILED ||
      runtime.lifecycle == TargetLifecycle::RETIRED)
    reasons.push_back({EligibilityReason::TARGET_OFFLINE, "target lifecycle " + std::string(to_string(runtime.lifecycle))});
  if (runtime.lifecycle == TargetLifecycle::DEGRADED)
    reasons.push_back({EligibilityReason::TARGET_DEGRADED, "target degraded"});
  if (runtime.lifecycle == TargetLifecycle::DISCOVERED || runtime.lifecycle == TargetLifecycle::REGISTERED ||
      runtime.lifecycle == TargetLifecycle::PROBING)
    reasons.push_back({EligibilityReason::TARGET_OFFLINE, "target is not ready yet"});
  if (!runtime.reachable)
    reasons.push_back({EligibilityReason::TARGET_UNREACHABLE, "target reported unreachable"});
  if (!runtime.dynamic_current || runtime.lifecycle == TargetLifecycle::REVALIDATION_REQUIRED)
    reasons.push_back({EligibilityReason::TARGET_REVALIDATION_REQUIRED, "dynamic target evidence requires revalidation"});

  // Operation support.
  const bool op_supported =
      std::find(target.supported_ops.begin(), target.supported_ops.end(), in.op->op_class) != target.supported_ops.end();
  if (!op_supported) reasons.push_back({EligibilityReason::OPERATION_UNSUPPORTED, "operation class not supported by target"});
  const auto op_cap_state = in.caps->state_of(std::string("operation:") + to_string(in.op->op_class));
  if (op_cap_state == CapabilityState::UNKNOWN)
    reasons.push_back({EligibilityReason::OPERATION_UNKNOWN, "operation capability UNKNOWN (fails closed)"});
  else if (op_cap_state == CapabilityState::UNSUPPORTED)
    reasons.push_back({EligibilityReason::OPERATION_UNSUPPORTED, "operation capability UNSUPPORTED"});
  else if (op_cap_state == CapabilityState::REVALIDATION_REQUIRED)
    reasons.push_back({EligibilityReason::TARGET_REVALIDATION_REQUIRED, "operation capability requires revalidation"});

  if (std::find(target.supported_data_types.begin(), target.supported_data_types.end(), in.op->shape.data_type) ==
      target.supported_data_types.end())
    reasons.push_back({EligibilityReason::DATATYPE_UNSUPPORTED, "data type not supported"});
  if (std::find(target.supported_layouts.begin(), target.supported_layouts.end(), in.op->shape.layout) ==
      target.supported_layouts.end())
    reasons.push_back({EligibilityReason::LAYOUT_UNSUPPORTED, "layout not supported"});
  if (target.alignment_constraint > 1 &&
      (in.op->shape.alignment == 0 || in.op->shape.alignment % target.alignment_constraint != 0))
    reasons.push_back({EligibilityReason::ALIGNMENT_UNSUPPORTED, "data alignment violates target constraint"});

  // Data currency and reachability.
  if (!in.data->present) reasons.push_back({EligibilityReason::DATA_UNREACHABLE, "data not present in domain"});
  if (!in.data->current) reasons.push_back({EligibilityReason::DATA_STALE, "data not current"});
  if (!in.data->dynamic_current)
    reasons.push_back({EligibilityReason::DATA_STALE, "data evidence requires revalidation"});
  if (in.data->dataset_generation != in.op->dataset_generation)
    reasons.push_back({EligibilityReason::DATA_WRONG_GENERATION, "data generation does not match operation"});
  if (in.data->region_generation != in.op->region_generation)
    reasons.push_back({EligibilityReason::DATA_WRONG_GENERATION, "region generation does not match operation"});
  if (in.dataset != nullptr && in.dataset->generation != in.op->dataset_generation)
    reasons.push_back({EligibilityReason::DATA_WRONG_GENERATION, "operation is not for the registered dataset generation"});
  if (in.region != nullptr) {
    if (in.region->dataset != in.op->dataset)
      reasons.push_back({EligibilityReason::DATA_WRONG_GENERATION, "region belongs to another dataset"});
    if (in.region->generation != in.op->region_generation)
      reasons.push_back({EligibilityReason::DATA_WRONG_GENERATION, "operation is not for the registered region generation"});
    if (in.region->integrity == IntegrityState::CORRUPT || in.region->integrity == IntegrityState::SUSPECT)
      reasons.push_back({EligibilityReason::DATA_STALE, "region integrity is " + std::string(to_string(in.region->integrity))});
  }
  if (!target.memory_domains.empty() &&
      std::find(target.memory_domains.begin(), target.memory_domains.end(), in.data->memory_domain) == target.memory_domains.end())
    reasons.push_back({EligibilityReason::DATA_UNREACHABLE, "data is in a memory domain the target is not bound to"});
  if (!in.data->reachable) reasons.push_back({EligibilityReason::DATA_UNREACHABLE, "data not reachable from target"});

  // Workspace / concurrency.
  if (target.max_input_bytes != 0 && in.op->input_bytes > target.max_input_bytes)
    reasons.push_back({EligibilityReason::INSUFFICIENT_WORKSPACE, "input exceeds what the target takes"});
  if (op_workspace_required(*in.op, in.program) > target.workspace_bytes)
    reasons.push_back({EligibilityReason::INSUFFICIENT_WORKSPACE, "workspace requirement exceeds target budget"});
  if (runtime.concurrency_in_use >= target.concurrency_capacity)
    reasons.push_back({EligibilityReason::CONCURRENCY_EXHAUSTED, "target concurrency capacity exhausted"});

  // Program compatibility.
  if (in.op->program.has_value()) {
    if (in.program == nullptr || in.program->id != in.op->program.value() ||
        in.program->lifecycle != ProgramLifecycle::READY)
      reasons.push_back({EligibilityReason::PROGRAM_INCOMPATIBLE, "program not READY or not registered"});
    if (in.program != nullptr && in.program->op_class != in.op->op_class)
      reasons.push_back({EligibilityReason::PROGRAM_INCOMPATIBLE, "program operation class mismatch"});
    if (in.program != nullptr && std::find(in.program->data_types.begin(), in.program->data_types.end(), in.op->shape.data_type) == in.program->data_types.end())
      reasons.push_back({EligibilityReason::PROGRAM_INCOMPATIBLE, "program data type mismatch"});
    if (in.program != nullptr && in.program->generation != in.op->program_generation.value_or(ProgramGeneration()))
      reasons.push_back({EligibilityReason::PROGRAM_INCOMPATIBLE, "program generation mismatch"});
    if (in.program != nullptr && !in.program->layouts.empty() &&
        std::find(in.program->layouts.begin(), in.program->layouts.end(), in.op->shape.layout) == in.program->layouts.end())
      reasons.push_back({EligibilityReason::PROGRAM_INCOMPATIBLE, "program layout mismatch"});
    if (in.program != nullptr && in.program->target_kind != TargetKind::UNKNOWN && in.program->target_kind != target.kind)
      reasons.push_back({EligibilityReason::PROGRAM_INCOMPATIBLE, "program is for another kind of target"});
  }

  // Authority freshness.
  if (in.current_target_generation != nullptr && target.generation != *in.current_target_generation)
    reasons.push_back({EligibilityReason::WRONG_TARGET_GENERATION, "target generation is stale"});
  if (in.current_worker_boot != nullptr && runtime.owner_boot != *in.current_worker_boot)
    reasons.push_back({EligibilityReason::WRONG_WORKER_BOOT, "target owned by a different worker boot"});
  if (!in.caps->dynamic_current) reasons.push_back({EligibilityReason::EVIDENCE_STALE, "capability evidence stale"});
  if (in.caps->target_generation != target.generation)
    reasons.push_back({EligibilityReason::EVIDENCE_STALE, "capability evidence is for another target generation"});

  // Bounds of the operation and the policy.
  if (in.policy->max_near_memory_input_bytes != 0 && in.op->input_bytes > in.policy->max_near_memory_input_bytes)
    reasons.push_back({EligibilityReason::POLICY_DENIED, "input exceeds what the policy allows near memory"});
  if (runtime.performance.latency_ns == 0)
    reasons.push_back({EligibilityReason::INSUFFICIENT_CONFIDENCE, "execution latency is not known"});
  if (in.op->max_tolerated_latency_ns != 0 && estimated_latency_ns(runtime) > in.op->max_tolerated_latency_ns)
    reasons.push_back({EligibilityReason::POLICY_DENIED, "estimated latency exceeds what the operation tolerates"});
  if (runtime.performance.throughput_bps < in.op->required_throughput_bps)
    reasons.push_back({EligibilityReason::POLICY_DENIED, "throughput is below what the operation requires"});
  if (runtime.performance.confidence < in.policy->required_confidence)
    reasons.push_back({EligibilityReason::INSUFFICIENT_CONFIDENCE, "performance confidence below policy threshold"});

  return reasons;
}

inline bool operation_supported(const TargetDefinition& t, OperationClass op) {
  return std::find(t.supported_ops.begin(), t.supported_ops.end(), op) != t.supported_ops.end();
}

// A ranked candidate after hard filtering.
struct RankedCandidate {
  NearMemoryTargetId target;
  NearMemoryTargetGeneration generation;
  Decision decision = Decision::NEAR_MEMORY_SELECTED;
  std::uint64_t movement_avoided_bytes = 0;
  std::uint64_t total_cost_ns = 0;
  std::uint64_t estimated_latency_ns = 0;
  double confidence = 0.0;
  std::vector<std::string> factors;
};

// Deterministic ranking: a strict total order (score, movement, latency, confidence, id) so the
// result is independent of insertion order. Ties are broken by identity, never by input order.
inline std::vector<RankedCandidate> rank_candidates(std::vector<RankedCandidate> candidates) {
  std::sort(candidates.begin(), candidates.end(), [](const RankedCandidate& a, const RankedCandidate& b) {
    if (a.total_cost_ns != b.total_cost_ns) return a.total_cost_ns < b.total_cost_ns;
    if (a.movement_avoided_bytes != b.movement_avoided_bytes) return a.movement_avoided_bytes > b.movement_avoided_bytes;
    if (a.estimated_latency_ns != b.estimated_latency_ns) return a.estimated_latency_ns < b.estimated_latency_ns;
    if (a.confidence != b.confidence) return a.confidence > b.confidence;
    return a.target.value() < b.target.value();  // final deterministic tie-break
  });
  return candidates;
}

}  // namespace nmc
