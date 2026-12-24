// What Near-Memory Compute promises, one case per promise. Without an argument all cases run,
// otherwise the named one. Nothing here waits for a time: only for frames, for what a program
// says, and for its end.
#include "nmc/backend.hpp"
#include "nmc/checksum.hpp"
#include "nmc/coordinator.hpp"
#include "nmc/net.hpp"
#include "nmc/system_discovery.hpp"

// Windows headers after the nmc headers (their macros collide with nmc enumerators).
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include "proc.hpp"
#undef ERROR

#include <chrono>
#include <cmath>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <thread>

using namespace nmc;
namespace fs = std::filesystem;

namespace {

std::vector<std::pair<std::string, void (*)()>>& cases() {
  static std::vector<std::pair<std::string, void (*)()>> all;
  return all;
}
struct Case { Case(const char* name, void (*run)()) { cases().emplace_back(name, run); } };
#define TEST(name) static void name(); static const Case case_##name(#name, name); static void name()
#define CHECK(cond) do { if (!(cond)) throw std::runtime_error("line " + std::to_string(__LINE__) + ": " #cond); } while (0)

constexpr std::uint64_t kGiB = 1ull << 30;
constexpr std::uint64_t kMs = 1'000'000;

struct TempDir {
  fs::path dir = fs::temp_directory_path() /
                 ("nmc_contract_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
  TempDir() { fs::create_directories(dir); }
  ~TempDir() { std::error_code ec; fs::remove_all(dir, ec); }
  fs::path file(const char* name = "state.bin") const { return dir / name; }
};

// What a worker shows of itself: one synthetic target that can sum, and the data of a region.
struct Shown {
  WorkerId worker = WorkerId::make();
  WorkerBootId boot = WorkerBootId::make();
  RegisterTargetMsg rt;
  CapabilityMsg cap;
  DataEvidenceMsg ev;
  HeartbeatMsg hb;
  Shown() {
    rt.target = NearMemoryTargetId::make(); rt.generation = NearMemoryTargetGeneration(1);
    rt.provider = ProviderKind::SYNTHETIC; rt.kind = TargetKind::MEMORY_SIDE_PROCESSOR; rt.synthetic = true;
    rt.name = "t"; rt.ops = {OperationClass::SUM}; rt.data_types = {DataType::U8}; rt.layouts = {Layout::CONTIGUOUS};
    rt.max_input_bytes = 16 * kGiB; rt.alignment = 1; rt.concurrency = 2; rt.workspace = 1 << 20;
    cap.target = rt.target; cap.generation = CapabilityGeneration(1); cap.evidence_generation = EvidenceGeneration(1);
    cap.entries = {{"operation:SUM", CapabilityState::SUPPORTED}};
    ev.region = DataRegionId::make(); ev.region_generation = DataRegionGeneration(1);
    ev.dataset = DatasetId::make(); ev.dataset_generation = DatasetGeneration(1);
    ev.memory_domain = MemoryDomainId::make(); ev.memory_domain_generation = MemoryDomainGeneration(1);
    ev.present = ev.current = ev.reachable = true;
    hb.target = rt.target; hb.lifecycle = TargetLifecycle::READY; hb.reachable = true;
    hb.latency_ns = 12 * kMs; hb.throughput_bps = 100 * kGiB; hb.confidence = 0.95;
    own(boot);
  }
  void own(const WorkerBootId& b) { boot = b; rt.owner_boot = b; cap.publisher = b; ev.publisher = b; }
  OperationSpec op(std::uint64_t bytes = 8 * kGiB) const {
    OperationSpec o;
    o.id = OperationId::make(); o.generation = OperationGeneration(1); o.op_class = OperationClass::SUM;
    o.dataset = ev.dataset; o.dataset_generation = DatasetGeneration(1);
    o.region = ev.region; o.region_generation = DataRegionGeneration(1);
    o.shape = DataShape{bytes, DataType::U8, Layout::CONTIGUOUS, 1};
    o.input_bytes = bytes; o.output_bytes = 8; o.output_data_type = DataType::U64;
    o.retry_class = RetryClass::REPLAY_SAFE; o.integrity = IntegrityRequirement::CHECKED;
    o.policy = PolicyId(1); o.policy_generation = PolicyGeneration(1);
    return o;
  }
};

struct Rig : Shown {
  Coordinator c;
  DataRegionDescriptor rg;
  explicit Rig(const std::function<void(Rig&)>& change = {}) {
    rg.id = ev.region; rg.generation = DataRegionGeneration(1); rg.dataset = ev.dataset;
    rg.dataset_generation = DatasetGeneration(1); rg.memory_domain = ev.memory_domain; rg.window = {0, 64};
    rg.shape = DataShape{4096, DataType::U8, Layout::CONTIGUOUS, 1}; rg.integrity = IntegrityState::INTACT;
    if (change) change(*this);
    MemoryDomainDescriptor md; md.id = ev.memory_domain; md.generation = MemoryDomainGeneration(1);
    DatasetDescriptor ds; ds.id = ev.dataset; ds.generation = DatasetGeneration(1); ds.name = "ds";
    CHECK(c.register_memory_domain(md)); CHECK(c.register_dataset(ds)); CHECK(c.register_region(rg));
    CHECK(show(c));
  }
  // Binds the current boot and shows everything to a coordinator.
  bool show(Coordinator& to) {
    return to.bind_worker_session(worker, boot, "w") && to.apply_register_target(rt) && to.apply_capability(cap) &&
           to.apply_data_evidence(ev) && to.apply_heartbeat(hb);
  }
  Result<Coordinator::PlanOutput> ask(const OperationSpec& o) {
    CHECK(c.create_operation(o));
    return c.plan(o.id);
  }
  bool created(const OperationSpec& o) { auto r = ask(o); return r && r.value().created; }
  bool created() { return created(op()); }
  ExecutionPlanId plan(const OperationSpec& o) {
    auto r = ask(o);
    CHECK(r && r.value().created);
    return r.value().plan.id;
  }
  ExecutionPlanId reserved(const OperationSpec& o) { auto p = plan(o); CHECK(c.reserve(p)); return p; }
  ExecutionPlanId reserved() { return reserved(op()); }
  Result<Coordinator::DispatchOutput> prepare(const ExecutionPlanId& p) {
    return c.prepare_dispatch(p, DispatchId::make(), AttemptId::make());
  }
  DispatchMsg dispatched(const OperationSpec& o) {
    const auto p = reserved(o);
    auto d = prepare(p);
    CHECK(d); CHECK(c.confirm_dispatched(p, d.value().message.dispatch));
    return d.value().message;
  }
  DispatchMsg dispatched() { return dispatched(op()); }
  static ResultMsg result(const DispatchMsg& m) {
    const auto r = host_local_execute(BackendRequest{m.op_class, m.data_type, {m.payload.data(), m.payload.size()}, m.payload.size()});
    CHECK(r.ok);
    ResultMsg x;
    x.plan = m.plan; x.plan_gen = m.plan_gen; x.dispatch = m.dispatch; x.attempt = m.attempt;
    x.target = m.target; x.target_gen = m.target_gen; x.worker_boot = m.worker_boot; x.epoch = m.epoch;
    x.dataset_gen = m.dataset_gen; x.region_gen = m.region_gen; x.operation_gen = m.operation_gen;
    x.result_gen = ResultGeneration(1); x.output = r.output; x.output_digest = to_hex(r.digest);
    return x;
  }
  TargetLifecycle lifecycle(const Coordinator& of) const { return of.state().target_runtime.at(rt.target).lifecycle; }
  TargetLifecycle lifecycle() const { return lifecycle(c); }
  bool policy(std::uint64_t id, const std::function<void(Policy&)>& change) {
    Policy p; p.id = PolicyId(id); p.generation = PolicyGeneration(1); p.name = "p";
    change(p);
    return c.register_policy(p).has_value();
  }
  OperationSpec under(std::uint64_t policy_id, std::uint64_t bytes = 8 * kGiB) const {
    OperationSpec o = op(bytes); o.policy = PolicyId(policy_id); return o;
  }
  Program program(std::uint64_t gen = 1) const {
    Program p; p.id = KernelOrProgramId(7); p.generation = ProgramGeneration(gen); p.name = "sum";
    p.op_class = OperationClass::SUM; p.data_types = {DataType::U8}; p.layouts = {Layout::CONTIGUOUS};
    p.lifecycle = ProgramLifecycle::READY; p.validated = true;
    return p;
  }
  OperationSpec with_program() const {
    OperationSpec o = op(); o.program = KernelOrProgramId(7); o.program_generation = ProgramGeneration(1); return o;
  }
  // Another coordinator with the saved state of this one.
  void restart(Coordinator& next) {
    TempDir t;
    CHECK(c.save(t.file()));
    CHECK(next.load(t.file()));
  }
};

}  // namespace

// ---- Lifecycles ----
TEST(retired_target_stays_retired_in_a_new_epoch) {
  Rig r;
  CHECK(r.c.retire_target(r.rt.target));
  r.c.advance_epoch();
  CHECK(!r.c.apply_heartbeat(r.hb));
  CHECK(r.lifecycle() == TargetLifecycle::RETIRED);
}
TEST(failed_target_stays_failed_when_its_worker_ends) {
  Rig r;
  r.hb.lifecycle = TargetLifecycle::FAILED;
  CHECK(r.c.apply_heartbeat(r.hb));
  CHECK(r.c.fence_worker(r.boot));
  CHECK(r.lifecycle() == TargetLifecycle::FAILED);
}
TEST(draining_target_stays_draining_in_a_new_epoch) {
  Rig r;
  CHECK(r.c.begin_drain(r.rt.target));
  r.c.advance_epoch();
  CHECK(r.c.apply_heartbeat(r.hb));
  CHECK(r.lifecycle() == TargetLifecycle::DRAINING);
}
TEST(retired_target_stays_retired_after_a_restart) {
  Rig r;
  CHECK(r.c.retire_target(r.rt.target));
  Coordinator next;
  r.restart(next);
  CHECK(next.state().target_runtime.count(r.rt.target) == 1);
  CHECK(r.lifecycle(next) == TargetLifecycle::RETIRED);
  r.own(WorkerBootId::make());
  CHECK(!r.show(next));
}
TEST(draining_target_stays_draining_after_a_restart) {
  Rig r;
  CHECK(r.c.begin_drain(r.rt.target));
  Coordinator next;
  r.restart(next);
  r.own(WorkerBootId::make());
  CHECK(r.show(next));
  CHECK(r.lifecycle(next) == TargetLifecycle::DRAINING);
}
TEST(recovered_target_can_be_shown_again) {
  Rig r;
  Coordinator next;
  r.restart(next);
  r.own(WorkerBootId::make());
  CHECK(r.show(next));
  const auto o = r.op();
  CHECK(next.create_operation(o));
  const auto p = next.plan(o.id);
  CHECK(p && p.value().created);
}
TEST(recovered_target_needs_its_worker_first) {
  Rig r;
  Coordinator next;
  r.restart(next);
  CHECK(!next.apply_heartbeat(r.hb));
  CHECK(next.inspect_text().find("lifecycle=REVALIDATION_REQUIRED") != std::string::npos);
}

// ---- Registration ----
TEST(target_of_a_live_worker_cannot_be_taken_over) {
  Rig r;
  const auto other = WorkerBootId::make();
  CHECK(r.c.bind_worker_session(WorkerId::make(), other, "other"));
  r.rt.generation = NearMemoryTargetGeneration(2);
  r.rt.owner_boot = other;
  CHECK(!r.c.apply_register_target(r.rt));
  CHECK(r.c.state().target_runtime.at(r.rt.target).owner_boot == r.boot);
}
TEST(new_target_generation_ends_the_plans_of_the_former) {
  Rig r;
  const auto p = r.reserved();
  const auto d = r.dispatched();
  r.rt.generation = NearMemoryTargetGeneration(2);
  CHECK(r.c.apply_register_target(r.rt));
  CHECK(r.c.lifecycle_of(p) == ExecutionLifecycle::FENCED);
  CHECK(r.c.lifecycle_of(d.plan) == ExecutionLifecycle::OUTCOME_UNKNOWN);
  CHECK(r.c.state().reservations.at(r.rt.target).reserved_slots == 0);
}
TEST(capability_of_the_former_target_generation_does_not_count) {
  Rig r;
  r.rt.generation = NearMemoryTargetGeneration(2);
  CHECK(r.c.apply_register_target(r.rt));
  CHECK(r.c.apply_heartbeat(r.hb));
  CHECK(!r.created());
}
TEST(synthetic_target_is_never_shown_as_real) {
  Rig r([](Rig& x) { x.rt.synthetic = false; });
  CHECK(r.c.state().targets.at(r.rt.target).synthetic);
  CHECK(r.c.inspect_text().find("class=REAL") == std::string::npos);
}
TEST(undefined_target_kind_is_refused) {
  Rig r;
  r.rt.target = NearMemoryTargetId::make();
  r.rt.kind = static_cast<TargetKind>(99);
  CHECK(!r.c.apply_register_target(r.rt));
}

// ---- Evidence ----
TEST(capability_comes_from_the_owner_of_the_target) {
  Rig r;
  const auto other = WorkerBootId::make();
  CHECK(r.c.bind_worker_session(WorkerId::make(), other, "other"));
  r.cap.publisher = other;
  r.cap.generation = CapabilityGeneration(2);
  CHECK(!r.c.apply_capability(r.cap));
}
TEST(older_capability_is_refused) {
  Rig r([](Rig& x) { x.cap.generation = CapabilityGeneration(2); });
  r.cap.generation = CapabilityGeneration(1);
  CHECK(!r.c.apply_capability(r.cap));
  CHECK(r.c.state().capabilities.at(r.rt.target).generation == CapabilityGeneration(2));
}
TEST(unknown_capability_key_is_refused) {
  Rig r;
  r.cap.entries.push_back({"operation:EVERYTHING", CapabilityState::SUPPORTED});
  CHECK(!r.c.apply_capability(r.cap));
}
TEST(unsupported_capability_is_not_eligible) {
  Rig r([](Rig& x) { x.cap.entries = {{"operation:SUM", CapabilityState::UNSUPPORTED}}; });
  CHECK(!r.created());
}
TEST(older_data_is_refused) {
  Rig r;
  r.ev.dataset_generation = DatasetGeneration(2);
  CHECK(r.c.apply_data_evidence(r.ev));
  r.ev.dataset_generation = DatasetGeneration(1);
  CHECK(!r.c.apply_data_evidence(r.ev));
  CHECK(!r.created());
}
TEST(evidence_for_another_dataset_is_refused) {
  Rig r;
  r.ev.dataset = DatasetId::make();
  CHECK(!r.c.apply_data_evidence(r.ev));
}
TEST(region_generation_has_to_match) {
  Rig r;
  r.ev.region_generation = DataRegionGeneration(2);
  CHECK(r.c.apply_data_evidence(r.ev));
  CHECK(!r.created());
}
TEST(operation_on_another_dataset_than_its_region_is_not_eligible) {
  Rig r;
  auto o = r.op();
  o.dataset = DatasetId::make();
  CHECK(!r.created(o));
}
TEST(corrupt_region_is_not_eligible) {
  Rig r([](Rig& x) { x.rg.integrity = IntegrityState::CORRUPT; });
  CHECK(!r.created());
}
TEST(failure_reported_by_a_heartbeat_ends_the_plans) {
  Rig r;
  const auto p = r.reserved();
  const auto d = r.dispatched();
  r.hb.lifecycle = TargetLifecycle::FAILED;
  CHECK(r.c.apply_heartbeat(r.hb));
  CHECK(r.c.lifecycle_of(p) == ExecutionLifecycle::FENCED);
  CHECK(r.c.lifecycle_of(d.plan) == ExecutionLifecycle::OUTCOME_UNKNOWN);
  CHECK(!r.c.apply_result(Rig::result(d)));
}
TEST(confidence_is_between_zero_and_one) {
  Rig r;
  for (const double bad : {std::numeric_limits<double>::quiet_NaN(), 1.5, -0.1}) {
    r.hb.confidence = bad;
    CHECK(!r.c.apply_heartbeat(r.hb));
  }
}

// ---- Constraints and economics ----
TEST(reported_queue_is_part_of_the_cost) {
  Rig r([](Rig& x) { x.hb.queue_depth = 10'000; });
  CHECK(!r.created());
}
TEST(target_input_limit_is_kept) {
  Rig r([](Rig& x) { x.rt.max_input_bytes = kGiB; });
  CHECK(!r.created());
}
TEST(policy_input_limit_is_kept) {
  Rig r;
  CHECK(r.policy(5, [](Policy& p) { p.max_near_memory_input_bytes = kGiB; }));
  CHECK(!r.created(r.under(5)));
}
TEST(tolerated_latency_is_kept) {
  Rig r;
  auto o = r.op();
  o.max_tolerated_latency_ns = kMs;
  CHECK(!r.created(o));
}
TEST(required_throughput_is_kept) {
  Rig r;
  auto o = r.op();
  o.required_throughput_bps = 200 * kGiB;
  CHECK(!r.created(o));
}
TEST(only_permitted_fallbacks_are_taken) {
  Rig r;
  CHECK(r.policy(5, [](Policy& p) { p.permitted_fallbacks = {Decision::MOVEMENT_REQUIRED}; }));
  const auto out = r.ask(r.under(5, 4096));
  CHECK(out && !out.value().created);
  CHECK(out.value().decision == Decision::REJECT);
}
TEST(policy_generation_has_to_match) {
  Rig r;
  auto o = r.op();
  o.policy_generation = PolicyGeneration(2);
  CHECK(!r.created(o));
}
TEST(policy_bias_counts) {
  Rig r;
  CHECK(r.policy(5, [](Policy& p) { p.near_memory_bias = -0.999999; }));
  CHECK(!r.created(r.under(5)));
}
TEST(near_memory_required_does_not_fall_back) {
  Rig r;
  CHECK(r.policy(5, [](Policy& p) { p.outcome = PolicyOutcome::NEAR_MEMORY_REQUIRED; }));
  const auto out = r.ask(r.under(5, 4096));
  CHECK(out);
  CHECK(out.value().decision == Decision::NEAR_MEMORY_SELECTED && out.value().created);
}
TEST(program_generation_has_to_match) {
  Rig r;
  CHECK(r.c.register_program(r.program(2)));
  CHECK(!r.created(r.with_program()));
}
TEST(program_workspace_counts) {
  Rig r;
  auto p = r.program();
  p.workspace_bytes = 2 << 20;
  CHECK(r.c.register_program(p));
  CHECK(!r.created(r.with_program()));
}
TEST(program_layout_has_to_match) {
  Rig r;
  auto p = r.program();
  p.layouts = {Layout::TILED};
  CHECK(r.c.register_program(p));
  CHECK(!r.created(r.with_program()));
}
TEST(unknown_alignment_is_not_aligned) {
  Rig r([](Rig& x) { x.rt.alignment = 64; });
  auto o = r.op();
  o.shape.alignment = 0;
  CHECK(!r.created(o));
}
TEST(probing_target_is_not_ready) {
  Rig r([](Rig& x) { x.hb.lifecycle = TargetLifecycle::PROBING; });
  CHECK(!r.created());
}
TEST(unknown_latency_is_not_free) {
  Rig r([](Rig& x) { x.hb.latency_ns = 0; });
  CHECK(!r.created());
}
TEST(huge_latency_is_not_cheap) {
  Rig r([](Rig& x) { x.hb.latency_ns = 1ull << 63; });
  CHECK(!r.created());
}
TEST(candidate_without_evidence_is_named) {
  Rig r;
  r.rt.target = NearMemoryTargetId::make();
  CHECK(r.c.apply_register_target(r.rt));  // no capability, no heartbeat
  const auto out = r.ask(r.op());
  CHECK(out && out.value().created);
  CHECK(!out.value().rejected.empty());
}

// ---- Authority ----
TEST(offline_target_stops_the_dispatch) {
  Rig r;
  const auto p = r.reserved();
  r.hb.lifecycle = TargetLifecycle::OFFLINE;
  CHECK(r.c.apply_heartbeat(r.hb));
  CHECK(!r.prepare(p));
}
TEST(unreachable_data_stops_the_dispatch) {
  Rig r;
  const auto p = r.reserved();
  r.ev.reachable = false;
  CHECK(r.c.apply_data_evidence(r.ev));
  CHECK(!r.prepare(p));
}
TEST(confirmation_checks_the_authority_again) {
  Rig r;
  const auto p = r.reserved();
  const auto d = r.prepare(p);
  CHECK(d);
  r.ev.dataset_generation = DatasetGeneration(2);
  CHECK(r.c.apply_data_evidence(r.ev));
  CHECK(!r.c.confirm_dispatched(p, d.value().message.dispatch));
}
TEST(completion_is_for_the_target_of_its_plan) {
  Rig r;
  auto x = Rig::result(r.dispatched());
  x.target = NearMemoryTargetId::make();
  CHECK(!r.c.apply_result(x));
}
TEST(completion_names_its_result_generation) {
  Rig r;
  auto x = Rig::result(r.dispatched());
  x.result_gen = ResultGeneration();
  CHECK(!r.c.apply_result(x));
}
TEST(result_on_former_data_is_not_committed) {
  Rig r;
  const auto d = r.dispatched();
  r.ev.dataset_generation = DatasetGeneration(2);
  CHECK(r.c.apply_data_evidence(r.ev));
  CHECK(!r.c.apply_result(Rig::result(d)));
  CHECK(r.c.lifecycle_of(d.plan) == ExecutionLifecycle::SUPERSEDED);
  CHECK(r.c.state().reservations.at(r.rt.target).reserved_slots == 0);
}
TEST(non_retryable_work_runs_once) {
  Rig r;
  for (const bool cancel : {false, true}) {
    auto o = r.op();
    o.retry_class = RetryClass::NON_RETRYABLE;
    const auto d = r.dispatched(o);
    if (cancel) CHECK(r.c.cancel_plan(d.plan)); else CHECK(r.c.apply_result(Rig::result(d)));
    CHECK(!r.c.plan(o.id));
  }
}
TEST(non_retryable_work_runs_once_across_a_restart) {
  Rig r;
  auto o = r.op();
  o.retry_class = RetryClass::AT_MOST_ONCE_REQUIRED;
  r.dispatched(o);
  Coordinator next;
  r.restart(next);
  CHECK(!next.plan(o.id));
}
TEST(replay_safe_work_with_unknown_outcome_can_run_again) {
  Rig r;
  const auto o = r.op();
  const auto d = r.dispatched(o);
  CHECK(r.c.fence_worker(r.boot));
  CHECK(r.c.lifecycle_of(d.plan) == ExecutionLifecycle::OUTCOME_UNKNOWN);
  Shown next;  // another worker with the same data
  const auto data = r.ev;
  static_cast<Shown&>(r) = next;
  r.ev = data;
  r.ev.publisher = next.boot;
  CHECK(r.show(r.c));
  const auto p = r.c.plan(o.id);
  CHECK(p && p.value().created);
}
TEST(unknown_outcome_cannot_be_cancelled) {
  Rig r;
  const auto d = r.dispatched();
  CHECK(r.c.fence_worker(r.boot));
  CHECK(!r.c.cancel_plan(d.plan));
  CHECK(r.c.lifecycle_of(d.plan) == ExecutionLifecycle::OUTCOME_UNKNOWN);
}
TEST(retirement_leaves_dispatched_work_unknown) {
  Rig r;
  const auto d = r.dispatched();
  CHECK(r.c.retire_target(r.rt.target));
  CHECK(r.c.lifecycle_of(d.plan) == ExecutionLifecycle::OUTCOME_UNKNOWN);
}

// ---- Workers ----
TEST(ended_worker_boot_never_returns) {
  Rig r;
  CHECK(r.c.fence_worker(r.boot));
  CHECK(!r.c.bind_worker_session(r.worker, r.boot, "w"));
  CHECK(!r.c.apply_data_evidence(r.ev));
  CHECK(!r.c.apply_heartbeat(r.hb));
}
TEST(new_boot_of_a_worker_ends_the_former) {
  Rig r;
  const auto p = r.reserved();
  CHECK(r.c.bind_worker_session(r.worker, WorkerBootId::make(), "w"));
  CHECK(r.lifecycle() == TargetLifecycle::REVALIDATION_REQUIRED);
  CHECK(r.c.lifecycle_of(p) == ExecutionLifecycle::FENCED);
}
TEST(worker_without_an_identity_is_refused) {
  Coordinator c;
  CHECK(!c.bind_worker_session(WorkerId(), WorkerBootId::make(), "w"));
  CHECK(!c.bind_worker_session(WorkerId::make(), WorkerBootId(), "w"));
}

// ---- Definitions ----
TEST(undefined_operation_values_are_refused) {
  Rig r;
  auto a = r.op(); a.op_class = static_cast<OperationClass>(99);
  auto b = r.op(); b.retry_class = static_cast<RetryClass>(99);
  auto d = r.op(); d.integrity = static_cast<IntegrityRequirement>(99);
  CHECK(!r.c.create_operation(a)); CHECK(!r.c.create_operation(b)); CHECK(!r.c.create_operation(d));
}
TEST(input_size_is_the_size_of_the_data) {
  Rig r;
  auto o = r.op();
  o.shape.element_count = 4096;
  CHECK(!r.c.create_operation(o));
}
TEST(program_without_its_generation_is_refused) {
  Rig r;
  auto o = r.op();
  o.program = KernelOrProgramId(7);
  CHECK(!r.c.create_operation(o));
}
TEST(policy_numbers_are_checked) {
  Rig r;
  CHECK(!r.policy(5, [](Policy& p) { p.required_confidence = std::numeric_limits<double>::quiet_NaN(); }));
  CHECK(!r.policy(6, [](Policy& p) { p.near_memory_bias = std::numeric_limits<double>::infinity(); }));
  CHECK(!r.policy(7, [](Policy& p) { p.outcome = static_cast<PolicyOutcome>(9); }));
}

// ---- State file ----
namespace {
// A state as the former version wrote it: one policy, one operation, one dispatched plan.
struct Version1 {
  std::uint64_t epoch = 5;
  std::uint8_t durable = 1;
  bool twice = false;
  OperationId op = OperationId(40);
  ExecutionPlanId plan = ExecutionPlanId(50);
  std::vector<std::uint8_t> payload() const {
    ByteWriter w;
    w.write_u64(9); w.write_u64(epoch);
    w.write_u64(twice ? 2 : 1);
    for (int i = 0; i < (twice ? 2 : 1); ++i) { w.write_u64(3); w.write_u64(1); w.write_string("md"); w.write_u8(durable); }
    w.write_u64(0); w.write_u64(0); w.write_u64(0);  // datasets, regions, programs
    w.write_u64(1); w.write_u64(1); w.write_u64(1); w.write_string("default"); w.write_string("UNCONSTRAINED");
    w.write_u64(0); w.write_f64(0); w.write_f64(0); w.write_u8(1); w.write_u64(0); w.write_u8(0);
    w.write_u64(1); w.write_u64(op.value()); w.write_u64(1); w.write_string("SUM");
    for (std::uint64_t v : {11, 1, 12, 1}) w.write_u64(v);
    w.write_string("U8"); w.write_string("CONTIGUOUS"); w.write_u64(64); w.write_u64(1);
    w.write_u64(64); w.write_u64(8); w.write_u64(0); w.write_string("U64"); w.write_u8(1); w.write_u64(0); w.write_u64(0);
    w.write_string("CHECKED"); w.write_string("REPLAY_SAFE"); w.write_u64(1); w.write_u64(1); w.write_u8(0); w.write_string("old");
    w.write_u64(0);  // targets
    w.write_u64(1); w.write_u64(plan.value()); w.write_u64(1);
    for (int i = 0; i < 8; ++i) w.write_u64(1);
    w.write_u8(0);
    for (int i = 0; i < 4; ++i) w.write_u64(1);
    w.write_u64(1); w.write_u64(1); w.write_u64(op.value()); w.write_string("SUM");
    for (std::uint64_t v : {11, 1, 12, 1}) w.write_u64(v);
    w.write_string("DISPATCHED"); w.write_u64(1); w.write_u64(0); w.write_u8(1); w.write_u64(60); w.write_u8(1); w.write_u64(61);
    w.write_string("REPLAY_SAFE"); w.write_string("NEAR_MEMORY_SELECTED"); w.write_u64(0);
    w.write_u64(0);  // results
    return w.take();
  }
  void write(const fs::path& path) const {
    const auto p = payload();
    Crc32 c; c.update_u32(PersistentStore::kMagic); c.update_u16(1); c.update_u64(p.size()); c.update(p.data(), p.size());
    ByteWriter w; w.write_u32(PersistentStore::kMagic); w.write_u16(1); w.write_u64(p.size());
    w.write_raw(p.data(), p.size()); w.write_u32(c.digest());
    std::ofstream(path, std::ios::binary).write(reinterpret_cast<const char*>(w.buffer().data()), static_cast<std::streamsize>(w.size()));
  }
  bool loads() const {
    TempDir t;
    write(t.file());
    Coordinator c;
    return c.load(t.file()).has_value();
  }
};
}  // namespace

TEST(state_of_the_former_version_is_read) {
  Version1 old;
  TempDir t;
  old.write(t.file());
  Coordinator c;
  CHECK(c.load(t.file()));
  CHECK(c.current_epoch() == CoordinatorEpoch(6));
  CHECK(c.has_operation(old.op));
  CHECK(c.lifecycle_of(old.plan) == ExecutionLifecycle::OUTCOME_UNKNOWN);
}
TEST(malformed_state_is_refused) {
  Version1 flag; flag.durable = 2;
  Version1 twice; twice.twice = true;
  Version1 last; last.epoch = std::numeric_limits<std::uint64_t>::max();
  CHECK(!flag.loads()); CHECK(!twice.loads()); CHECK(!last.loads());
}
TEST(operation_with_a_program_survives_a_restart) {
  Rig r;
  CHECK(r.c.register_program(r.program()));
  auto o = r.with_program();
  o.description = "with a program";
  CHECK(r.c.create_operation(o));
  Coordinator next;
  r.restart(next);
  CHECK(next.state().operations.at(o.id).description == "with a program");
  CHECK(next.state().operations.at(o.id).program_generation == ProgramGeneration(1));
}
TEST(epoch_never_goes_back) {
  Rig r;
  Coordinator next;
  for (int i = 0; i < 20; ++i) next.advance_epoch();
  const auto before = next.current_epoch();
  r.restart(next);
  CHECK(next.current_epoch() >= before);
}
TEST(history_keeps_the_latest_results) {
  Rig r;
  std::vector<ExecutionPlanId> plans;
  for (int i = 0; i < 4200; ++i) {
    const auto d = r.dispatched();
    CHECK(r.c.apply_result(Rig::result(d)));
    plans.push_back(d.plan);
  }
  Coordinator next;
  r.restart(next);
  for (std::size_t i = plans.size() - 50; i < plans.size(); ++i) CHECK(next.has_result(plans[i]) && next.has_plan(plans[i]));
}
TEST(saved_lists_are_complete) {
  Rig r;
  auto p = r.program();
  p.data_types.assign(70, DataType::U8);
  p.data_types.push_back(DataType::F32);
  CHECK(r.c.register_program(p));
  Coordinator next;
  r.restart(next);
  const auto types = next.state().programs.at(p.id).data_types;
  CHECK(std::find(types.begin(), types.end(), DataType::F32) != types.end());
}

// ---- Messages ----
TEST(bytes_after_a_message_make_it_malformed) {
  ByteWriter w;
  HelloMsg h; h.worker = WorkerId(1); h.worker_boot = WorkerBootId(2); h.name = "w";
  encode_hello(w, h); w.write_u8(0);
  ByteReader r(w.buffer().data(), w.size());
  CHECK(!decode_hello(r));
  ByteWriter x;
  encode_client_dispatch(x, ClientDispatchMsg{ExecutionPlanId(1)}); x.write_u8(0);
  ByteReader y(x.buffer().data(), x.size());
  CHECK(!decode_client_dispatch(y));
}
TEST(flags_are_zero_or_one) {
  ByteWriter w;
  DataEvidenceMsg m; m.region = DataRegionId(1); m.present = m.current = m.reachable = true;
  encode_data_evidence(w, m);
  auto bytes = w.take();
  // Three flags in a row, each written as 1.
  std::size_t at = bytes.size();
  for (std::size_t i = 0; i + 2 < bytes.size(); ++i)
    if (bytes[i] == 1 && bytes[i + 1] == 1 && bytes[i + 2] == 1) at = i;
  CHECK(at < bytes.size());
  bytes[at] = 2;
  ByteReader r(bytes.data(), bytes.size());
  CHECK(!decode_data_evidence(r));
}
TEST(undefined_values_in_messages_are_refused) {
  ByteWriter w;
  DispatchMsg d; d.op_class = static_cast<OperationClass>(99);
  encode_dispatch(w, d);
  ByteReader r(w.buffer().data(), w.size());
  CHECK(!decode_dispatch(r));
  ByteWriter x;
  ClientReplyMsg m; m.decision = static_cast<Decision>(99);
  encode_client_reply(x, m);
  ByteReader y(x.buffer().data(), x.size());
  CHECK(!decode_client_reply(y));
}

// ---- Transport, engines, discovery ----
TEST(invalid_address_is_not_every_address) {
  TcpListener l;
  CHECK(!l.listen("not-an-address", 0));
}
TEST(socket_without_a_connection_is_not_valid) { CHECK(!TcpSocket().valid()); }
TEST(port_belongs_to_one_listener) {
  TcpListener a, b;
  CHECK(a.listen("127.0.0.1", 0));
  CHECK(!b.listen("127.0.0.1", a.bound_port()));
}
TEST(network_can_be_used_again_after_cleanup) {
  CHECK(net_init());
  net_cleanup();
  TcpListener l;
  CHECK(l.listen("127.0.0.1", 0));
}
TEST(engines_execute_only_what_they_can) {
  const std::vector<std::uint8_t> some{1, 2, 3, 4};
  for (auto* run : {&host_local_execute, &synthetic_execute}) {
    CHECK(!run(BackendRequest{OperationClass::SUM, DataType::F32, {some.data(), some.size()}, some.size()}).ok);
    CHECK(!run(BackendRequest{OperationClass::MIN, DataType::U8, {}, 0}).ok);
    CHECK(run(BackendRequest{OperationClass::MAX, DataType::U8, {some.data(), some.size()}, some.size()}).ok);
  }
}
TEST(software_renderer_is_not_a_gpu) {
  for (const auto& g : discover_system().gpus) CHECK(g.name.find("Basic Render") == std::string::npos);
}
TEST(cache_levels_are_told_apart) {
  // The largest cache of a machine with a last-level cache is not its second level.
  const auto d = discover_system();
  CHECK(d.cpu.l3_cache_bytes > 0 || d.cpu.l2_cache_bytes < (4u << 20) * std::uint64_t(d.cpu.physical_cores));
}

// ---- Programs ----
namespace {
struct Child : proc::Child {
  Child(const char* exe, const std::vector<std::string>& args) {
    auto r = proc::spawn(exe, args);
    CHECK(r);
    static_cast<proc::Child&>(*this) = std::move(r.value());
  }
  ~Child() { stop(1); }
  Child(const Child&) = delete;
  Child& operator=(const Child&) = delete;
};

// A connection of a test, as a worker or as a client.
struct Peer {
  TcpSocket s;
  std::uint64_t corr = 1;
  explicit Peer(std::uint16_t port) { auto c = tcp_connect("127.0.0.1", port); CHECK(c); s = std::move(c.value()); }
  explicit Peer(TcpSocket t) : s(std::move(t)) {}
  bool send(FrameType type, ByteWriter& w) {
    const auto p = w.take();
    return send_frame(s, type, {p.data(), p.size()}, corr++).has_value();
  }
  // The next frame of a type; no value when the connection ends first.
  std::optional<std::vector<std::uint8_t>> receive(FrameType type) {
    for (;;) {
      auto f = recv_frame(s);
      if (f.status != FrameReceive::Status::Ok) return std::nullopt;
      if (f.header.type == type) return f.payload;
    }
  }
  // Until everything sent before was dealt with (or the connection was ended).
  void sync() { ByteWriter w; if (send(FrameType::PING, w)) receive(FrameType::PONG); }
  void hello(const Shown& x) {
    HelloMsg m; m.worker = x.worker; m.worker_boot = x.boot; m.name = "peer";
    ByteWriter w; encode_hello(w, m); CHECK(send(FrameType::HELLO, w));
  }
  void show(const Shown& x) {
    hello(x);
    { ByteWriter w; encode_register_target(w, x.rt); CHECK(send(FrameType::REGISTER_TARGET, w)); }
    { ByteWriter w; encode_capability(w, x.cap); CHECK(send(FrameType::CAPABILITY, w)); }
    { ByteWriter w; encode_data_evidence(w, x.ev); CHECK(send(FrameType::DATA_EVIDENCE, w)); }
    { ByteWriter w; encode_heartbeat(w, x.hb); CHECK(send(FrameType::HEARTBEAT, w)); }
    sync();
  }
  ClientReplyMsg ask(FrameType type, ByteWriter& w) {
    CHECK(send(type, w));
    const auto p = receive(FrameType::CLIENT_REPLY);
    CHECK(p);
    ByteReader r(p->data(), p->size());
    auto m = decode_client_reply(r);
    CHECK(m);
    return *m;
  }
  bool create(const OperationSpec& o) { ByteWriter w; encode_client_register_op(w, {o}); return ask(FrameType::CLIENT_REGISTER_OPERATION, w).ok; }
  ClientReplyMsg plan(const OperationSpec& o) {
    CHECK(create(o));
    ByteWriter w; encode_client_plan(w, {o.id});
    return ask(FrameType::CLIENT_PLAN, w);
  }
  ClientReplyMsg dispatch(const ExecutionPlanId& p) { ByteWriter w; encode_client_dispatch(w, {p}); return ask(FrameType::CLIENT_DISPATCH, w); }
  DispatchMsg dispatched() {
    const auto p = receive(FrameType::DISPATCH);
    CHECK(p);
    ByteReader r(p->data(), p->size());
    auto m = decode_dispatch(r);
    CHECK(m);
    return *m;
  }
  bool result(const ResultMsg& m) { ByteWriter w; encode_result(w, m); return send(FrameType::RESULT, w); }
};

struct Server : Child {
  std::uint16_t port = 0;
  explicit Server(std::vector<std::string> args = {}) : Child(NMC_COORDINATOR_EXE, with_port(std::move(args))) {
    std::string line;
    CHECK(read_line(line) && line.rfind("PORT ", 0) == 0);
    port = static_cast<std::uint16_t>(std::stoi(line.substr(5)));
  }
  static std::vector<std::string> with_port(std::vector<std::string> a) { a.insert(a.end(), {"--port", "0"}); return a; }
};

// The worker program with the test as its coordinator.
struct WorkerProgram {
  TcpListener listener;
  std::optional<Child> child;
  std::optional<Peer> peer;
  explicit WorkerProgram(std::vector<std::string> args = {}) {
    CHECK(listener.listen("127.0.0.1", 0));
    args.insert(args.end(), {"--coordinator", "127.0.0.1:" + std::to_string(listener.bound_port())});
    child.emplace(NMC_WORKER_EXE, args);
    auto c = listener.accept();
    CHECK(c);
    peer.emplace(std::move(c.value()));
  }
};
}  // namespace

TEST(result_from_another_connection_is_not_accepted) {
  Server c;
  Shown x;
  Peer w(c.port), k(c.port), other(c.port);
  w.show(x);
  const auto p = k.plan(x.op());
  CHECK(p.created);
  ClientReplyMsg reply;
  std::thread client([&] { reply = k.dispatch(p.plan); });
  const auto d = w.dispatched();
  auto forged = Rig::result(d);
  forged.output_digest = "forged";
  other.result(forged);
  other.sync();
  w.result(Rig::result(d));
  client.join();
  CHECK(reply.committed);
}
TEST(refused_result_leaves_the_outcome_unknown) {
  Server c;
  Shown x;
  Peer w(c.port), k(c.port);
  w.show(x);
  const auto p = k.plan(x.op());
  CHECK(p.created);
  ClientReplyMsg reply;
  std::thread client([&] { reply = k.dispatch(p.plan); });
  auto m = Rig::result(w.dispatched());
  m.attempt = AttemptId::make();
  w.result(m);
  client.join();
  CHECK(!reply.committed && reply.ambiguous);
}
TEST(heartbeat_counts_for_the_own_target_only) {
  Server c;
  Shown x, y;
  Peer w(c.port), other(c.port), k(c.port);
  w.show(x);
  other.hello(y);
  y.hb.target = x.rt.target;
  y.hb.lifecycle = TargetLifecycle::OFFLINE;
  { ByteWriter b; encode_heartbeat(b, y.hb); CHECK(other.send(FrameType::HEARTBEAT, b)); }
  other.sync();
  CHECK(k.plan(x.op()).created);
}
TEST(second_connection_of_a_boot_does_not_end_the_first) {
  Server c;
  Shown x;
  Peer w(c.port), k(c.port);
  w.show(x);
  {
    Peer twin(c.port);
    twin.hello(x);
    twin.sync();
    // The coordinator closes its side after it has dealt with the end of the connection.
    ::shutdown(static_cast<SOCKET>(twin.s.native_handle()), SD_SEND);
    while (recv_frame(twin.s).status == FrameReceive::Status::Ok) {}
  }
  CHECK(k.plan(x.op()).created);
}
TEST(refused_worker_is_told) {
  Server c;
  Shown x;
  x.boot = WorkerBootId();
  Peer w(c.port);
  w.hello(x);
  { ByteWriter b; CHECK(w.send(FrameType::PING, b)); }
  const auto f = recv_frame(w.s);
  CHECK(f.status == FrameReceive::Status::Ok && f.header.type == static_cast<FrameType>(9));
}
TEST(unreadable_state_is_not_replaced) {
  TempDir t;
  std::ofstream(t.file(), std::ios::binary) << "not a state";
  Child c(NMC_COORDINATOR_EXE, {"--port", "0", "--persist", t.file().string()});
  std::string line;
  while (c.read_line(line)) CHECK(line.rfind("PORT ", 0) != 0);
  CHECK(c.wait() == 3);
  std::ifstream in(t.file(), std::ios::binary);
  CHECK(std::string(std::istreambuf_iterator<char>(in), {}) == "not a state");
}
TEST(epoch_is_saved_before_anything_is_served) {
  TempDir t;
  { Server c({"--persist", t.file().string(), "--epoch", "7"}); }
  Coordinator next;
  CHECK(next.load(t.file()));
  CHECK(next.current_epoch() == CoordinatorEpoch(8));
}
TEST(accepted_operation_is_durable) {
  TempDir t;
  Shown x;
  const auto o = x.op();
  {
    Server c({"--persist", t.file().string()});
    Peer k(c.port);
    CHECK(k.create(o));
  }
  Coordinator next;
  CHECK(next.load(t.file()));
  CHECK(next.has_operation(o.id));
}
TEST(dispatch_is_durable_before_it_runs) {
  TempDir t;
  Shown x;
  auto o = x.op();
  o.retry_class = RetryClass::NON_RETRYABLE;
  {
    Server c({"--persist", t.file().string()});
    Peer w(c.port), k(c.port);
    w.show(x);
    const auto p = k.plan(o);
    CHECK(p.created);
    ByteWriter b; encode_client_dispatch(b, {p.plan});
    CHECK(k.send(FrameType::CLIENT_DISPATCH, b));
    w.dispatched();
  }
  Coordinator next;
  CHECK(next.load(t.file()));
  CHECK(!next.plan(o.id));
}
TEST(shutdown_ends_the_coordinator) {
  Server c;
  Peer idle(c.port), k(c.port);
  ByteWriter w; encode_shutdown(w, ShutdownMsg{"test"});
  CHECK(k.send(FrameType::SHUTDOWN, w));
  CHECK(c.wait() == 0);
}
TEST(programs_refuse_wrong_arguments) {
  CHECK(Child(NMC_COORDINATOR_EXE, {"--port", "abc"}).wait() == 2);
  CHECK(Child(NMC_COORDINATOR_EXE, {"--epoch", "0"}).wait() == 2);
  CHECK(Child(NMC_WORKER_EXE, {"--coordinator", "127.0.0.1:99999"}).wait() == 2);
}
#ifdef NMC_CLI_EXE
TEST(cli_refuses_wrong_arguments) {
  CHECK(Child(NMC_CLI_EXE, {"discover", "more"}).wait() == 2);
  CHECK(Child(NMC_CLI_EXE, {"nothing"}).wait() == 2);
  CHECK(Child(NMC_CLI_EXE, {"plan"}).wait() == 0);
}
#endif
TEST(worker_ends_when_it_is_refused) {
  WorkerProgram w({"--synthetic"});
  CHECK(w.peer->receive(FrameType::HEARTBEAT));
  ByteWriter b; encode_error(b, ErrorMsg{"E_TEST", "refused"});
  CHECK(w.peer->send(static_cast<FrameType>(9), b));
  CHECK(w.child->wait() == 3);
}
TEST(worker_executes_only_its_own_dispatch) {
  WorkerProgram w({"--synthetic"});
  CHECK(w.peer->receive(FrameType::HEARTBEAT));
  DispatchMsg d; d.plan = ExecutionPlanId(1); d.dispatch = DispatchId(2); d.worker_boot = WorkerBootId(3); d.payload = {1, 2};
  { ByteWriter b; encode_dispatch(b, d); CHECK(w.peer->send(FrameType::DISPATCH, b)); }
  CHECK(!w.peer->receive(FrameType::RESULT));
}
TEST(real_worker_offers_only_what_it_executes) {
  WorkerProgram w;
  const auto p = w.peer->receive(FrameType::REGISTER_TARGET);
  CHECK(p);
  ByteReader r(p->data(), p->size());
  const auto m = decode_register_target(r);
  CHECK(m && !m->ops.empty());
  const std::vector<std::uint8_t> some{1, 2, 3, 4};
  for (const auto o : m->ops) CHECK(host_local_execute(BackendRequest{o, DataType::U8, {some.data(), some.size()}, some.size()}).ok);
}

int main(int argc, char** argv) {
  int failed = 0, run = 0;
  for (const auto& [name, test] : cases()) {
    if (argc > 1 && name != argv[1]) continue;
    ++run;
    try {
      test();
      std::printf("ok   %s\n", name.c_str());
    } catch (const std::exception& e) {
      ++failed;
      std::printf("FAIL %s: %s\n", name.c_str(), e.what());
    }
    std::fflush(stdout);
  }
  std::printf("%d cases, %d failed\n", run, failed);
  return run == 0 || failed ? 1 : 0;
}
