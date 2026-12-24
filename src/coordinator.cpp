#include "nmc/coordinator.hpp"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <functional>
#include <string>
#include <string_view>
#include <type_traits>

#include "nmc/digest.hpp"
#include "nmc/util.hpp"

namespace nmc {

namespace {
constexpr std::uint64_t kDefaultConventionalBandwidthBps = 40'000'000'000ull;
constexpr std::uint64_t kDefaultConventionalLatencyNs = 50'000ull;
constexpr std::uint64_t kMaxSamplePayload = 16 * 1024;      // 16 KiB representative input
constexpr std::size_t kMaxPersistCount = 4096;
constexpr std::size_t kMaxPersistIds = 1u << 20;      // operations that must not run again, withdrawn targets
constexpr std::uint32_t kStateV2 = 0x32434D4E;        // "NMC2": starts what format version 2 appends
constexpr std::size_t kMaxPersistList = 64;           // per-record list bound (ops, data types, ...)

// Terminal plan states: nothing moves a plan out of them.
bool plan_terminal(ExecutionLifecycle l) {
  return l == ExecutionLifecycle::COMMITTED || l == ExecutionLifecycle::FAILED ||
         l == ExecutionLifecycle::CANCELLED || l == ExecutionLifecycle::SUPERSEDED ||
         l == ExecutionLifecycle::FENCED || l == ExecutionLifecycle::OUTCOME_UNKNOWN;
}

bool terminal_target(TargetLifecycle l) { return l == TargetLifecycle::RETIRED || l == TargetLifecycle::FAILED; }

// Out of service by a decision or a failure, which outlasts a restart; a heartbeat does not undo it.
bool withdrawn_target(TargetLifecycle l) { return terminal_target(l) || l == TargetLifecycle::DRAINING; }

template <class E>
bool valid_enums(const std::vector<E>& list) {
  return std::all_of(list.begin(), list.end(), [](E e) { return valid_enum(e); });
}

// Whether an operation may run again after it may have run once.
bool replayable(RetryClass c) { return c == RetryClass::REPLAY_SAFE || c == RetryClass::IDEMPOTENT; }

// Takes the dynamic evidence of a target away; what has ended or drains goes on doing so.
void revalidate_target(TargetRuntime& rt) {
  rt.dynamic_current = false;
  rt.reachable = false;
  if (!withdrawn_target(rt.lifecycle)) rt.lifecycle = TargetLifecycle::REVALIDATION_REQUIRED;
}

bool same_definition(const TargetDefinition& a, const TargetDefinition& b) {
  return a.provider == b.provider && a.kind == b.kind && a.synthetic == b.synthetic &&
         a.supported_ops == b.supported_ops && a.supported_data_types == b.supported_data_types &&
         a.supported_layouts == b.supported_layouts && a.max_input_bytes == b.max_input_bytes &&
         a.alignment_constraint == b.alignment_constraint && a.concurrency_capacity == b.concurrency_capacity &&
         a.workspace_bytes == b.workspace_bytes;
}

// Returns a plan's admission (slot and workspace) to its target, exactly once.
void release_admission(RuntimeState& st, ExecutionPlan& plan) {
  auto rs = st.reservations.find(plan.target);
  if (rs != st.reservations.end()) {
    rs->second.reserved_slots -= std::min(rs->second.reserved_slots, plan.reserved_slots);
    rs->second.reserved_workspace -= std::min(rs->second.reserved_workspace, plan.reserved_workspace);
  }
  plan.reserved_slots = 0;
  plan.reserved_workspace = 0;
}

// Ends a non-terminal plan when its authority is revoked: work that may already be running
// becomes OUTCOME_UNKNOWN, anything else `otherwise`. Its admission is returned.
void end_plan(RuntimeState& st, ExecutionPlan& plan, ExecutionLifecycle otherwise) {
  plan.lifecycle = (plan.lifecycle == ExecutionLifecycle::DISPATCHED ||
                    plan.lifecycle == ExecutionLifecycle::RUNNING ||
                    plan.lifecycle == ExecutionLifecycle::VERIFYING)
                       ? ExecutionLifecycle::OUTCOME_UNKNOWN
                       : otherwise;
  release_admission(st, plan);
}

// Deterministic representative payload derived from the operation identity. The SYNTHETIC
// engine operates on this bounded representative buffer; logical input_bytes drives economics.
std::vector<std::uint8_t> build_sample_payload(const OperationSpec& op) {
  const std::uint64_t n = std::min<std::uint64_t>(op.input_bytes, kMaxSamplePayload);
  std::vector<std::uint8_t> out(static_cast<std::size_t>(n));
  std::uint64_t state = op.id.value() ^ 0x9E3779B97F4A7C15ull;
  for (auto& b : out) {
    state = state * 6364136223846793005ull + 1442695040888963407ull;
    b = static_cast<std::uint8_t>((state >> 33) & 0xFF);
  }
  return out;
}

template <class T>
void put_id(ByteWriter& w, const Id<T>& id) { w.write_u64(id.value()); }
template <class T>
bool get_id(ByteReader& r, Id<T>& id) {
  std::uint64_t v = 0;
  if (!r.read_u64(v)) return false;
  id = Id<T>(v);
  return true;
}
template <class T>
void put_gen(ByteWriter& w, const Generation<T>& g) { w.write_u64(g.value()); }
template <class T>
bool get_gen(ByteReader& r, Generation<T>& g) {
  std::uint64_t v = 0;
  if (!r.read_u64(v)) return false;
  g = Generation<T>(v);
  return true;
}
template <class E>
void put_enum(ByteWriter& w, E e) { w.write_string(to_string(e)); }
template <class E>
bool get_enum(ByteReader& r, E& e) {
  std::string s;
  if (!r.read_string(s)) return false;
  auto p = parse_enum<E>(s);
  if (!p) return false;
  e = *p;
  return true;
}

void put_bool(ByteWriter& w, bool b) { w.write_u8(b ? 1 : 0); }
bool get_bool(ByteReader& r, bool& b) { return r.read_bool(b); }

}  // namespace

Coordinator::Coordinator() {
  st_.coordinator_id = CoordinatorId::make();
  st_.epoch = CoordinatorEpoch(1);
  // Built-in default policy.
  Policy dflt;
  dflt.id = PolicyId(1);
  dflt.generation = PolicyGeneration(1);
  dflt.name = "default";
  dflt.outcome = PolicyOutcome::UNCONSTRAINED;
  st_.policies[dflt.id] = dflt;
}

Coordinator::Coordinator(CoordinatorId id) : Coordinator() { st_.coordinator_id = id; }

Result<void> Coordinator::attach_coordinator(CoordinatorId id) {
  std::lock_guard<std::mutex> lk(mu_);
  st_.coordinator_id = id;
  return Result<void>();
}

CoordinatorEpoch Coordinator::current_epoch() const {
  std::lock_guard<std::mutex> lk(mu_);
  return st_.epoch;
}

void Coordinator::advance_epoch() {
  std::lock_guard<std::mutex> lk(mu_);
  st_.epoch = CoordinatorEpoch(st_.epoch.value() + 1);
  // Advancing the epoch invalidates all dynamic authority and fences in-flight plans.
  for (auto& [tid, rt] : st_.target_runtime) {
    (void)tid;
    revalidate_target(rt);
  }
  for (auto& [tid, cs] : st_.capabilities) {
    (void)tid;
    cs.dynamic_current = false;
  }
  for (auto& [rid, ev] : st_.data_evidence) {
    (void)rid;
    ev.dynamic_current = false;
  }
  for (auto& [pid, plan] : st_.plans) {
    (void)pid;
    if (!plan_terminal(plan.lifecycle)) end_plan(st_, plan, ExecutionLifecycle::SUPERSEDED);
  }
  rebuild_active_plans_locked();
}

Result<void> Coordinator::register_memory_domain(const MemoryDomainDescriptor& md) {
  std::lock_guard<std::mutex> lk(mu_);
  if (md.id.is_null() || md.generation.is_null()) return make_error("E_ID_NULL", "null memory-domain identity");
  if (st_.memory_domains.count(md.id)) return make_error("E_DUP", "duplicate memory domain id");
  st_.memory_domains[md.id] = md;
  return Result<void>();
}

Result<void> Coordinator::register_dataset(const DatasetDescriptor& ds) {
  std::lock_guard<std::mutex> lk(mu_);
  if (ds.id.is_null() || ds.generation.is_null()) return make_error("E_ID_NULL", "null dataset identity");
  if (st_.datasets.count(ds.id)) return make_error("E_DUP", "duplicate dataset id");
  st_.datasets[ds.id] = ds;
  return Result<void>();
}

Result<void> Coordinator::register_region(const DataRegionDescriptor& rg) {
  std::lock_guard<std::mutex> lk(mu_);
  if (rg.id.is_null() || rg.generation.is_null()) return make_error("E_ID_NULL", "null region identity");
  if (!valid_enum(rg.shape.data_type) || !valid_enum(rg.shape.layout) || !valid_enum(rg.integrity))
    return make_error("E_ENUM", "undefined value in the region");
  if (st_.regions.count(rg.id)) return make_error("E_DUP", "duplicate region id");
  st_.regions[rg.id] = rg;
  return Result<void>();
}

Result<void> Coordinator::register_program(const Program& pg) {
  std::lock_guard<std::mutex> lk(mu_);
  if (pg.id.is_null() || pg.generation.is_null()) return make_error("E_ID_NULL", "null program identity");
  if (!valid_enum(pg.op_class) || !valid_enum(pg.target_kind) || !valid_enum(pg.lifecycle) ||
      !valid_enums(pg.data_types) || !valid_enums(pg.layouts))
    return make_error("E_ENUM", "undefined value in the program");
  if (st_.programs.count(pg.id)) return make_error("E_DUP", "duplicate program id");
  st_.programs[pg.id] = pg;
  return Result<void>();
}

Result<void> Coordinator::register_policy(const Policy& pl) {
  std::lock_guard<std::mutex> lk(mu_);
  if (pl.id.is_null() || pl.generation.is_null()) return make_error("E_ID_NULL", "null policy identity");
  if (pl.id == PolicyId(1)) return make_error("E_RESERVED", "policy id 1 is the built-in default");
  if (!valid_enum(pl.outcome) || !valid_enums(pl.permitted_fallbacks))
    return make_error("E_ENUM", "undefined value in the policy");
  if (!(pl.required_confidence >= 0.0 && pl.required_confidence <= 1.0) || !std::isfinite(pl.near_memory_bias) ||
      pl.near_memory_bias < -1.0)
    return make_error("E_POLICY", "policy confidence or bias out of range");
  if (st_.policies.count(pl.id)) return make_error("E_DUP", "duplicate policy id");
  st_.policies[pl.id] = pl;
  return Result<void>();
}

Result<void> Coordinator::create_operation(const OperationSpec& op) {
  std::lock_guard<std::mutex> lk(mu_);
  if (op.id.is_null() || op.generation.is_null()) return make_error("E_ID_NULL", "null operation identity");
  if (op.program.has_value() && op.program_generation.value_or(ProgramGeneration()).is_null())
    return make_error("E_ID_NULL", "operation names a program without its generation");
  if (!valid_enum(op.op_class) || !valid_enum(op.shape.data_type) || !valid_enum(op.shape.layout) ||
      !valid_enum(op.output_data_type) || !valid_enum(op.integrity) || !valid_enum(op.retry_class))
    return make_error("E_ENUM", "undefined value in the operation");
  // The size that economics are judged on is the size of the data that is described.
  const auto bytes = op.shape.element_bytes();
  if (!bytes || (op.shape.layout == Layout::CONTIGUOUS && *bytes != op.input_bytes))
    return make_error("E_OP_SHAPE", "input size does not match the data shape");
  if (st_.operations.count(op.id)) return make_error("E_DUP", "duplicate operation id");
  st_.operations[op.id] = op;
  return Result<void>();
}

Result<void> Coordinator::bind_worker_session(const WorkerId& w, const WorkerBootId& boot, const std::string& name) {
  std::lock_guard<std::mutex> lk(mu_);
  if (w.is_null() || boot.is_null()) return make_error("E_ID_NULL", "null worker identity");
  if (st_.ended_boots.count(boot)) return make_error("E_WORKER_ENDED", "this worker boot has ended");
  if (connected_locked(boot)) return make_error("E_DUP", "this worker boot is connected already");
  // A new incarnation of a worker ends the former one.
  const auto old = st_.workers.find(w);
  if (old != st_.workers.end() && old->second.boot != boot) end_boot_locked(WorkerBootId(old->second.boot));
  WorkerSession s;
  s.worker = w;
  s.boot = boot;
  s.name = name;
  s.connected = true;
  st_.workers[w] = s;
  return Result<void>();
}

Result<void> Coordinator::apply_register_target(const RegisterTargetMsg& msg) {
  std::lock_guard<std::mutex> lk(mu_);
  if (msg.target.is_null() || msg.generation.is_null()) return make_error("E_ID_NULL", "null target identity");
  if (st_.ended_boots.count(msg.owner_boot)) return make_error("E_WORKER_ENDED", "this worker boot has ended");
  if (!valid_enum(msg.provider) || !valid_enum(msg.kind) || !valid_enums(msg.ops) ||
      !valid_enums(msg.data_types) || !valid_enums(msg.layouts))
    return make_error("E_ENUM", "undefined value in the target");
  TargetDefinition def;
  def.id = msg.target;
  def.generation = msg.generation;
  def.provider = msg.provider;
  def.kind = msg.kind;
  def.name = msg.name;
  // Whatever part of the message says so makes the target synthetic.
  def.synthetic = msg.synthetic || msg.provider == ProviderKind::SYNTHETIC || msg.kind == TargetKind::SYNTHETIC;
  def.supported_ops = msg.ops;
  def.supported_data_types = msg.data_types;
  def.supported_layouts = msg.layouts;
  def.max_input_bytes = msg.max_input_bytes;
  def.alignment_constraint = msg.alignment;
  def.concurrency_capacity = msg.concurrency;
  def.workspace_bytes = msg.workspace;
  def.authority_owner = "worker";

  TargetRuntime rt;
  rt.id = msg.target;
  rt.owner_boot = msg.owner_boot;
  rt.lifecycle = TargetLifecycle::REGISTERED;
  rt.reachable = false;
  rt.dynamic_current = false;  // until a readiness heartbeat arrives

  const auto existing = st_.targets.find(msg.target);
  if (existing != st_.targets.end()) {
    const auto known = st_.target_runtime.find(msg.target);
    const bool shown = known != st_.target_runtime.end();
    const bool owner_lives = shown && connected_locked(known->second.owner_boot);
    if (owner_lives && known->second.owner_boot != msg.owner_boot)
      return make_error("E_TARGET_OWNED", "target belongs to another live worker");
    // The same generation again is how a target is shown anew after its worker or the
    // coordinator restarted; otherwise the generation has to advance.
    const bool revalidates = msg.generation == existing->second.generation && !owner_lives &&
                             !(shown && terminal_target(known->second.lifecycle)) &&
                             same_definition(def, existing->second);
    if (msg.generation <= existing->second.generation && !revalidates)
      return make_error("E_STALE_GENERATION", "target registration does not advance the target generation");
    if (revalidates && shown && known->second.lifecycle == TargetLifecycle::DRAINING)
      rt.lifecycle = TargetLifecycle::DRAINING;
    // Nothing that was granted or shown for the former registration holds for this one.
    end_plans_locked(msg.target);
    st_.capabilities.erase(msg.target);
  }

  st_.targets[msg.target] = def;
  st_.target_runtime[msg.target] = rt;
  return Result<void>();
}

Result<void> Coordinator::apply_capability(const CapabilityMsg& msg) {
  std::lock_guard<std::mutex> lk(mu_);
  if (msg.target.is_null()) return make_error("E_ID_NULL", "null target id");
  auto tit = st_.targets.find(msg.target);
  if (tit == st_.targets.end()) return make_error("E_TARGET_UNKNOWN", "target not registered");
  const auto rit = st_.target_runtime.find(msg.target);
  if (rit == st_.target_runtime.end()) return make_error("E_TARGET_UNKNOWN", "target not registered since the restart");
  if (auto refused = publisher_refused_locked(msg.publisher, rit->second.owner_boot); !refused) return refused;
  const auto old = st_.capabilities.find(msg.target);
  if (old != st_.capabilities.end() &&
      (msg.generation < old->second.generation || msg.evidence_generation < old->second.evidence_generation))
    return make_error("E_STALE_GENERATION", "older capability evidence than the current one");
  CapabilitySet cs;
  cs.target = msg.target;
  cs.target_generation = tit->second.generation;
  cs.generation = msg.generation;
  cs.evidence_id = EvidenceId::make();
  cs.evidence_generation = msg.evidence_generation;
  cs.publisher = msg.publisher;
  for (auto& e : msg.entries) {
    constexpr std::string_view kOperation = "operation:";
    if (e.key.rfind(kOperation, 0) != 0 || !parse_enum<OperationClass>(std::string_view(e.key).substr(kOperation.size())))
      return make_error("E_CAP_KEY", "unknown capability key " + e.key);
    CapabilityEntry en;
    en.id = CapabilityId::make();
    en.generation = CapabilityGeneration(1);
    en.target = msg.target;
    en.key = e.key;
    en.state = e.state;
    en.required_for_execution = true;
    if (!cs.entries.emplace(e.key, en).second) return make_error("E_CAP_KEY", "capability stated twice: " + e.key);
  }
  cs.dynamic_current = true;
  st_.capabilities[msg.target] = cs;
  return Result<void>();
}

Result<void> Coordinator::apply_data_evidence(const DataEvidenceMsg& msg) {
  std::lock_guard<std::mutex> lk(mu_);
  if (msg.region.is_null()) return make_error("E_ID_NULL", "null region id");
  if (auto refused = publisher_refused_locked(msg.publisher, msg.publisher); !refused) return refused;
  const auto rg = st_.regions.find(msg.region);
  if (rg != st_.regions.end() && !msg.dataset.is_null() && rg->second.dataset != msg.dataset)
    return make_error("E_DATASET", "the region belongs to another dataset");
  const auto old = st_.data_evidence.find(msg.region);
  if (old != st_.data_evidence.end() && (msg.region_generation < old->second.region_generation ||
                                         msg.dataset_generation < old->second.dataset_generation ||
                                         (msg.memory_domain == old->second.memory_domain &&
                                          msg.memory_domain_generation < old->second.memory_domain_generation)))
    return make_error("E_STALE_GENERATION", "older data than what was observed already");
  DataEvidence ev;
  ev.region = msg.region;
  ev.region_generation = msg.region_generation;
  ev.dataset_generation = msg.dataset_generation;
  ev.memory_domain = msg.memory_domain;
  ev.memory_domain_generation = msg.memory_domain_generation;
  ev.present = msg.present;
  ev.current = msg.current;
  ev.reachable = msg.reachable;
  ev.dynamic_current = true;
  ev.publisher = msg.publisher;
  st_.data_evidence[msg.region] = ev;
  return Result<void>();
}

Result<void> Coordinator::apply_heartbeat(const HeartbeatMsg& msg) {
  std::lock_guard<std::mutex> lk(mu_);
  auto rit = st_.target_runtime.find(msg.target);
  if (rit == st_.target_runtime.end()) return make_error("E_TARGET_UNKNOWN", "target runtime not found");
  TargetRuntime& rt = rit->second;
  // A terminal target cannot be resurrected by a heartbeat.
  if (terminal_target(rt.lifecycle)) return make_error("E_TARGET_TERMINAL", "target is terminal; heartbeat ignored");
  if (rt.owner_boot.is_null() && rt.lifecycle == TargetLifecycle::REVALIDATION_REQUIRED)
    return make_error("E_TARGET_OWNER", "no worker has shown this target since the restart");
  if (!valid_enum(msg.lifecycle)) return make_error("E_ENUM", "undefined lifecycle in the heartbeat");
  // Only its owner speaks for a target, and only while that incarnation lives.
  if (auto refused = publisher_refused_locked(msg.publisher, rt.owner_boot); !refused) return refused;
  if (st_.ended_boots.count(rt.owner_boot)) return make_error("E_WORKER_ENDED", "the owner of the target has ended");
  if (!(msg.confidence >= 0.0 && msg.confidence <= 1.0))
    return make_error("E_HEARTBEAT", "confidence is not between 0 and 1");
  // A drain is the coordinator's decision: a heartbeat may report a draining target offline,
  // failed or retired, but cannot return it to service.
  const bool keeps_drain = rt.lifecycle == TargetLifecycle::DRAINING &&
                           msg.lifecycle != TargetLifecycle::OFFLINE &&
                           msg.lifecycle != TargetLifecycle::FAILED &&
                           msg.lifecycle != TargetLifecycle::RETIRED;
  if (!keeps_drain) rt.lifecycle = msg.lifecycle;
  rt.reachable = msg.reachable;
  rt.current_queue_depth = msg.queue_depth;
  rt.performance.latency_ns = msg.latency_ns;
  rt.performance.throughput_bps = msg.throughput_bps;
  rt.performance.confidence = msg.confidence;
  rt.performance.measured = false;  // dynamic observation
  rt.dynamic_current = true;
  if (terminal_target(rt.lifecycle)) end_plans_locked(msg.target);  // nothing it was given can still count
  return Result<void>();
}

bool Coordinator::connected_locked(const WorkerBootId& boot) const {
  for (const auto& [wid, ws] : st_.workers) {
    (void)wid;
    if (ws.boot == boot && ws.connected) return true;
  }
  return false;
}

// Evidence without a publisher is the coordinator's own (in-process use).
Result<void> Coordinator::publisher_refused_locked(const WorkerBootId& publisher, const WorkerBootId& owner) const {
  if (publisher.is_null()) return Result<void>();
  if (st_.ended_boots.count(publisher)) return make_error("E_WORKER_ENDED", "this worker boot has ended");
  if (publisher != owner) return make_error("E_TARGET_OWNED", "the target belongs to another worker");
  return Result<void>();
}

// Ends every open plan on a target: what was dispatched may have run, the rest is fenced.
void Coordinator::end_plans_locked(const NearMemoryTargetId& target) {
  bool any = false;
  for (auto& [pid, plan] : st_.plans) {
    (void)pid;
    if (plan.target != target || plan_terminal(plan.lifecycle)) continue;
    end_plan(st_, plan, ExecutionLifecycle::FENCED);
    any = true;
  }
  if (any) rebuild_active_plans_locked();
}

// Takes away everything the authority of a worker boot stood for, for good.
void Coordinator::end_boot_locked(const WorkerBootId& boot) {
  if (!boot.is_null()) st_.ended_boots.insert(boot);
  for (auto& [tid, rt] : st_.target_runtime) {
    (void)tid;
    if (rt.owner_boot == boot) revalidate_target(rt);
  }
  for (auto& [tid, cs] : st_.capabilities) {
    (void)tid;
    if (cs.publisher == boot) cs.dynamic_current = false;
  }
  for (auto& [rid, ev] : st_.data_evidence) {
    (void)rid;
    if (ev.publisher == boot) ev.dynamic_current = false;
  }
  for (auto& [pid, plan] : st_.plans) {
    (void)pid;
    if (plan.authority.snapshot.worker_boot == boot && !plan_terminal(plan.lifecycle))
      end_plan(st_, plan, ExecutionLifecycle::FENCED);
  }
  rebuild_active_plans_locked();
}

void Coordinator::rebuild_active_plans_locked() {
  st_.active_plans.clear();
  for (const auto& [pid, plan] : st_.plans) {
    (void)pid;
    if (!plan_terminal(plan.lifecycle)) st_.active_plans[plan.operation] = plan.id;
  }
}

// Why a plan cannot be dispatched any more: its authority moved, or its target, data or
// capability is no longer eligible.  A plan found so is superseded and gives back what it holds.
Result<void> Coordinator::dispatchable_locked(ExecutionPlan& plan) {
  auto stale = staleness_locked(plan);
  if (stale.empty()) return Result<void>();
  plan.lifecycle = ExecutionLifecycle::SUPERSEDED;
  release_admission(st_, plan);
  const auto ait = st_.active_plans.find(plan.operation);
  if (ait != st_.active_plans.end() && ait->second == plan.id) st_.active_plans.erase(ait);
  std::string why;
  for (auto& s : stale) why += s.dimension + "; ";
  return make_error("E_STALE_PLAN", "plan stale before dispatch: " + why);
}

std::vector<EligibilityReasonDetail> Coordinator::ineligible_locked(const OperationSpec& op, const Policy& policy,
                                                                    const TargetDefinition& target) const {
  const auto trt = st_.target_runtime.find(target.id);
  const auto cit = st_.capabilities.find(target.id);
  const auto eit = st_.data_evidence.find(op.region);
  const auto rit = st_.regions.find(op.region);
  const auto dit = st_.datasets.find(op.dataset);
  HardFilterInput in;
  in.target = &target;
  in.runtime = trt == st_.target_runtime.end() ? nullptr : &trt->second;
  in.op = &op;
  in.data = eit == st_.data_evidence.end() ? nullptr : &eit->second;
  in.caps = cit == st_.capabilities.end() ? nullptr : &cit->second;
  in.policy = &policy;
  in.region = rit == st_.regions.end() ? nullptr : &rit->second;
  in.dataset = dit == st_.datasets.end() ? nullptr : &dit->second;
  if (op.program.has_value()) {
    const auto pit = st_.programs.find(op.program.value());
    if (pit != st_.programs.end()) in.program = &pit->second;
  }
  if (in.runtime) in.current_worker_boot = &in.runtime->owner_boot;
  in.current_target_generation = &target.generation;
  auto reasons = hard_filter(in);
  for (auto& r : reasons) r.target = target.id;
  return reasons;
}

std::vector<StaleReason> Coordinator::staleness_of(const ExecutionPlan& plan) const {
  std::lock_guard<std::mutex> lk(mu_);
  return staleness_locked(plan);
}

std::vector<StaleReason> Coordinator::staleness_locked(const ExecutionPlan& plan) const {
  std::vector<StaleReason> reasons;
  const auto& s = plan.authority.snapshot;
  if (st_.epoch != s.epoch) reasons.push_back({"epoch", "coordinator epoch moved"});

  const auto tdef = st_.targets.find(plan.target);
  const auto trt = st_.target_runtime.find(plan.target);
  const auto oit = st_.operations.find(plan.operation);
  const auto cit = st_.capabilities.find(plan.target);
  const auto eit = st_.data_evidence.find(plan.region);
  const auto dit = st_.datasets.find(plan.dataset);
  const auto rit = st_.regions.find(plan.region);

  // What the plan was made on has to be there still.
  if (tdef == st_.targets.end() || trt == st_.target_runtime.end()) reasons.push_back({"target", "target is not known"});
  if (oit == st_.operations.end()) reasons.push_back({"operation", "operation is not known"});
  if (cit == st_.capabilities.end()) reasons.push_back({"capability", "no capability evidence"});
  if (eit == st_.data_evidence.end()) reasons.push_back({"data", "no data evidence"});

  if (trt != st_.target_runtime.end() && trt->second.owner_boot != s.worker_boot)
    reasons.push_back({"worker_boot", "target owned by a different worker boot"});
  if (tdef != st_.targets.end() && tdef->second.generation != s.target_generation)
    reasons.push_back({"target_generation", "target generation moved"});
  if (dit != st_.datasets.end() && dit->second.generation != s.dataset_generation)
    reasons.push_back({"dataset_generation", "dataset generation moved"});
  if (rit != st_.regions.end() && rit->second.generation != s.region_generation)
    reasons.push_back({"region_generation", "region generation moved"});
  if (oit != st_.operations.end() && oit->second.generation != s.operation_generation)
    reasons.push_back({"operation_generation", "operation generation moved"});
  if (cit != st_.capabilities.end() && cit->second.generation != s.capability_generation)
    reasons.push_back({"capability_generation", "capability generation moved"});

  if (s.program_generation.has_value() && oit != st_.operations.end() && oit->second.program.has_value()) {
    const auto pit = st_.programs.find(oit->second.program.value());
    if (pit != st_.programs.end() && pit->second.generation != s.program_generation.value())
      reasons.push_back({"program_generation", "program generation moved"});
  }
  if (cit != st_.capabilities.end() && cit->second.evidence_generation != s.evidence_generation)
    reasons.push_back({"evidence_generation", "evidence generation moved"});

  if (trt != st_.target_runtime.end() && !trt->second.dynamic_current)
    reasons.push_back({"target_dynamic", "target dynamic evidence requires revalidation"});
  if (cit != st_.capabilities.end() && !cit->second.dynamic_current)
    reasons.push_back({"capability_dynamic", "capability evidence requires revalidation"});
  if (eit != st_.data_evidence.end()) {
    if (!eit->second.dynamic_current) reasons.push_back({"data_dynamic", "data evidence requires revalidation"});
    if (eit->second.dataset_generation != s.dataset_generation)
      reasons.push_back({"dataset_generation", "data current/observed generation mismatch"});
    if (eit->second.region_generation != s.region_generation)
      reasons.push_back({"region_generation", "region current/observed generation mismatch"});
    if (eit->second.memory_domain_generation != s.memory_domain_generation)
      reasons.push_back({"memory_domain_generation", "memory domain generation moved"});
  }
  if (oit != st_.operations.end() && tdef != st_.targets.end()) {
    const auto polit = st_.policies.find(oit->second.policy);
    if (polit == st_.policies.end()) {
      reasons.push_back({"policy", "policy is not known"});
    } else {
      if (polit->second.generation != s.policy_generation)
        reasons.push_back({"policy_generation", "policy generation moved"});
      // The same hard constraints that admitted it: state, reachability, capability, data, policy.
      for (const auto& r : ineligible_locked(oit->second, polit->second, tdef->second))
        reasons.push_back({"eligibility", std::string(to_string(r.reason)) + ": " + r.detail});
    }
  }
  return reasons;
}

Result<Coordinator::PlanOutput> Coordinator::plan(const OperationId& op_id) {
  std::lock_guard<std::mutex> lk(mu_);
  return plan_locked(op_id);
}

Result<Coordinator::PlanOutput> Coordinator::plan_locked(const OperationId& op_id) {
  PlanOutput out;
  const auto oit = st_.operations.find(op_id);
  if (oit == st_.operations.end()) return make_error("E_PLAN_OP", "operation not registered");
  const OperationSpec& op = oit->second;

  const auto polit = st_.policies.find(op.policy);
  if (polit == st_.policies.end()) return make_error("E_PLAN_POLICY", "operation references a missing policy");
  const Policy& policy = polit->second;
  if (policy.generation != op.policy_generation)
    return make_error("E_PLAN_POLICY", "operation is bound to another policy generation");

  const auto data_it = st_.data_evidence.find(op.region);
  const DataEvidence* data = (data_it != st_.data_evidence.end()) ? &data_it->second : nullptr;

  // Duplicate active-plan suppression for the same operation (O(1) via the hot-path index).
  if (st_.active_plans.count(op.id))
    return make_error("E_PLAN_ACTIVE", "an active plan already exists for this operation");
  // Work that may have run is not run again unless its retry class says that this is safe.
  if (st_.dispatched_once.count(op.id))
    return make_error("E_PLAN_REPLAY", "the operation may have run already and must not run twice");
  // A fallback is taken only where the policy permits it.
  const auto fallback = [&policy](Decision d) {
    if (policy.outcome == PolicyOutcome::NEAR_MEMORY_REQUIRED) return Decision::REJECT;
    const auto& ok = policy.permitted_fallbacks;
    return ok.empty() || std::find(ok.begin(), ok.end(), d) != ok.end() ? d : Decision::REJECT;
  };

  // Candidate filtering (hard eligibility first, then economics, then ranking).
  for (const auto& [tid, tdef] : st_.targets) {
    auto reasons = ineligible_locked(op, policy, tdef);
    if (!reasons.empty()) {
      for (auto& r : reasons)
        out.rejected.push_back(r);
      out.explanation.push_back("target " + std::to_string(tid.value()) + " rejected: " +
                                to_string(reasons.front().reason));
      continue;
    }

    // Economics.
    const TargetRuntime& runtime = st_.target_runtime.at(tid);
    const PerfEstimate& perf = runtime.performance;
    TransferEstimate tr;
    tr.bytes_to_move = op.input_bytes;
    tr.bandwidth_bps = kDefaultConventionalBandwidthBps;
    tr.latency_ns = kDefaultConventionalLatencyNs;
    tr.staging_cost_ns = 0;
    tr.serialization_cost_ns = 0;
    tr.registration_cost_ns = 0;

    ComputeCostEstimate conv;
    conv.execution_ns = op.input_bytes;  // documented deterministic default model
    conv.setup_ns = 0;
    conv.queue_delay_ns = 0;
    conv.result_return_bytes = op.output_bytes;

    ComputeCostEstimate near;
    near.execution_ns = perf.latency_ns;
    near.setup_ns = perf.setup_ns;
    // Conservatively modeled queue delay: the queue it reports, at least one execution.
    near.queue_delay_ns = saturating_mul_u64(perf.latency_ns, std::max<std::uint64_t>(1, runtime.current_queue_depth));
    near.result_return_bytes = op.output_bytes;
    near.confidence = perf.confidence;

    EconomicsResult econ = choose_path(tr, conv, near, policy.near_memory_bias);
    RankedCandidate cand;
    cand.target = tid;
    cand.generation = tdef.generation;
    cand.decision = econ.decision;
    cand.movement_avoided_bytes = econ.movement_avoided_bytes;
    cand.total_cost_ns = econ.near_total_ns;
    cand.estimated_latency_ns = estimated_latency_ns(runtime);
    cand.confidence = perf.confidence;
    for (auto& line : econ.explanation) cand.factors.push_back(line);
    out.ranked.push_back(std::move(cand));
  }

  out.ranked = rank_candidates(std::move(out.ranked));

  if (out.ranked.empty()) {
    out.decision = fallback(Decision::MOVEMENT_REQUIRED);
    out.explanation.push_back("no eligible near-memory target; " + std::string(to_string(out.decision)));
    return out;
  }

  const RankedCandidate& best = out.ranked.front();
  bool beneficial = best.decision == Decision::NEAR_MEMORY_SELECTED;
  if (!beneficial && policy.outcome == PolicyOutcome::NEAR_MEMORY_REQUIRED) {
    out.explanation.push_back("near memory is required by policy although it costs more");
    beneficial = true;
  }
  if (!beneficial) {
    out.decision = fallback(best.decision);
    out.explanation.push_back("best eligible candidate still not economically justified; " +
                              std::string(to_string(out.decision)));
    return out;
  }

  // Build the execution plan bound to current authority.
  const auto& trt = st_.target_runtime[best.target];
  const auto& tdef = st_.targets[best.target];
  const auto& cit = st_.capabilities[best.target];

  ExecutionPlan plan;
  plan.id = ExecutionPlanId::make();
  plan.generation = ExecutionPlanGeneration(1);
  plan.target = best.target;
  plan.target_generation = tdef.generation;
  plan.operation = op.id;
  plan.op_class = op.op_class;
  plan.dataset = op.dataset;
  plan.dataset_generation = op.dataset_generation;
  plan.region = op.region;
  plan.region_generation = op.region_generation;
  plan.lifecycle = ExecutionLifecycle::PLANNED;
  plan.retry_class = op.retry_class;
  plan.decision = Decision::NEAR_MEMORY_SELECTED;

  AuthoritySnapshot snap;
  snap.epoch = st_.epoch;
  snap.worker_boot = trt.owner_boot;
  snap.target = best.target;
  snap.target_generation = tdef.generation;
  snap.memory_domain_generation = data ? data->memory_domain_generation : MemoryDomainGeneration(1);
  snap.dataset_generation = op.dataset_generation;
  snap.region_generation = op.region_generation;
  snap.operation_generation = op.generation;
  snap.program_generation = op.program_generation;
  snap.capability_generation = cit.generation;
  snap.policy_generation = op.policy_generation;
  snap.evidence_generation = cit.evidence_generation;
  snap.plan_generation = plan.generation;
  plan.authority.snapshot = snap;
  plan.authority.plan = plan.id;
  plan.authority.plan_generation = plan.generation;

  plan.sequence = st_.next_sequence++;
  st_.plans[plan.id] = plan;
  st_.active_plans[op.id] = plan.id;
  out.plan = plan;
  out.decision = Decision::NEAR_MEMORY_SELECTED;
  out.created = true;
  out.explanation.push_back("selected target " + std::to_string(best.target.value()) + " (" + tdef.name + ")");
  return out;
}

Result<void> Coordinator::reserve(const ExecutionPlanId& plan_id) {
  std::lock_guard<std::mutex> lk(mu_);
  auto pit = st_.plans.find(plan_id);
  if (pit == st_.plans.end()) return make_error("E_PLAN_NOT_FOUND", "plan not found");
  ExecutionPlan& plan = pit->second;
  if (plan.lifecycle != ExecutionLifecycle::PLANNED)
    return make_error("E_PLAN_STATE", "plan not in PLANNED state for reservation");
  auto trt = st_.target_runtime.find(plan.target);
  if (trt == st_.target_runtime.end()) return make_error("E_TARGET_UNKNOWN", "target runtime missing");
  const TargetDefinition& tdef = st_.targets[plan.target];

  // Admission check (atomic under the lock).
  ReservationState& rs = st_.reservations[plan.target];
  if (rs.reserved_slots >= tdef.concurrency_capacity)
    return make_error("E_CONCURRENCY", "target concurrency capacity exhausted");
  if (rs.reserved_workspace > tdef.workspace_bytes)
    return make_error("E_WORKSPACE", "target workspace exhausted");

  if (trt->second.lifecycle == TargetLifecycle::DISCOVERED || trt->second.lifecycle == TargetLifecycle::REGISTERED ||
      trt->second.lifecycle == TargetLifecycle::PROBING || !trt->second.dynamic_current)
    return make_error("E_TARGET_UNAVAILABLE", "target has not shown that it is ready");
  // Drain gating.
  if (trt->second.lifecycle == TargetLifecycle::DRAINING || trt->second.lifecycle == TargetLifecycle::DEGRADED ||
      trt->second.lifecycle == TargetLifecycle::REVALIDATION_REQUIRED)
    return make_error("E_DRAIN", "target not accepting new admission");
  if (trt->second.lifecycle == TargetLifecycle::OFFLINE || trt->second.lifecycle == TargetLifecycle::FAILED ||
      trt->second.lifecycle == TargetLifecycle::RETIRED || !trt->second.reachable)
    return make_error("E_TARGET_UNAVAILABLE", "target offline, failed, retired or unreachable");

  std::uint64_t op_ws = 0;
  auto oit = st_.operations.find(plan.operation);
  if (oit != st_.operations.end()) {
    const auto prog = oit->second.program ? st_.programs.find(*oit->second.program) : st_.programs.end();
    op_ws = op_workspace_required(oit->second, prog == st_.programs.end() ? nullptr : &prog->second);
  }
  if (op_ws > tdef.workspace_bytes - rs.reserved_workspace)
    return make_error("E_WORKSPACE", "target workspace budget exceeded");

  ++rs.reserved_slots;
  rs.reserved_workspace += op_ws;
  plan.reserved_slots = 1;
  plan.reserved_workspace = op_ws;
  plan.lifecycle = ExecutionLifecycle::RESERVED;
  return Result<void>();
}

Result<Coordinator::DispatchOutput> Coordinator::prepare_dispatch(const ExecutionPlanId& plan_id,
                                                                  const DispatchId& dispatch_id,
                                                                  const AttemptId& attempt_id) {
  std::lock_guard<std::mutex> lk(mu_);
  auto pit = st_.plans.find(plan_id);
  if (pit == st_.plans.end()) return make_error("E_PLAN_NOT_FOUND", "plan not found");
  ExecutionPlan& plan = pit->second;
  if (plan.lifecycle != ExecutionLifecycle::RESERVED)
    return make_error("E_PLAN_STATE", "plan must be RESERVED before dispatch");

  if (auto ok = dispatchable_locked(plan); !ok) return ok.error();

  const auto oit = st_.operations.find(plan.operation);
  if (oit == st_.operations.end()) return make_error("E_PLAN_OP", "operation missing at dispatch");
  const OperationSpec& op = oit->second;

  const auto trt = st_.target_runtime.find(plan.target);
  if (trt == st_.target_runtime.end()) return make_error("E_TARGET_UNKNOWN", "target runtime missing");
  const WorkerBootId boot = trt->second.owner_boot;

  // Find the worker session for this boot.
  WorkerId worker;
  bool found = false;
  for (const auto& [wid, ws] : st_.workers) {
    if (ws.boot == boot) { worker = wid; found = true; break; }
  }
  if (!found) return make_error("E_WORKER_UNKNOWN", "no worker session bound to target boot");

  DispatchOutput out;
  out.ready = true;
  out.worker = worker;
  DispatchMsg& m = out.message;
  m.plan = plan.id;
  m.plan_gen = plan.generation;
  m.dispatch = dispatch_id;
  m.attempt = attempt_id;
  m.target = plan.target;
  m.target_gen = plan.target_generation;
  m.worker_boot = boot;
  m.epoch = st_.epoch;
  m.dataset_gen = plan.dataset_generation;
  m.region_gen = plan.region_generation;
  m.operation_gen = op.generation;
  m.has_program = op.program.has_value();
  if (op.program.has_value()) m.program_gen = op.program_generation.value_or(ProgramGeneration(1));
  m.op_class = op.op_class;
  m.data_type = op.shape.data_type;
  m.retry_class = op.retry_class;
  m.idempotent = (op.retry_class == RetryClass::IDEMPOTENT || op.retry_class == RetryClass::REPLAY_SAFE);
  m.require_verification = (op.integrity == IntegrityRequirement::CHECKED || op.integrity == IntegrityRequirement::STRICT ||
                            st_.policies.at(op.policy).require_verification);
  m.payload = build_sample_payload(op);

  plan.dispatch_id = dispatch_id;
  plan.attempt_id = attempt_id;
  return out;
}

Result<void> Coordinator::confirm_dispatched(const ExecutionPlanId& plan_id, const DispatchId& dispatch_id) {
  std::lock_guard<std::mutex> lk(mu_);
  auto pit = st_.plans.find(plan_id);
  if (pit == st_.plans.end()) return make_error("E_PLAN_NOT_FOUND", "plan not found");
  ExecutionPlan& plan = pit->second;
  if (!plan.dispatch_id.has_value() || plan.dispatch_id.value() != dispatch_id)
    return make_error("E_DISPATCH_MISMATCH", "dispatch id mismatch");
  if (plan.lifecycle != ExecutionLifecycle::RESERVED)
    return make_error("E_PLAN_STATE", "plan not in RESERVED state");
  if (auto ok = dispatchable_locked(plan); !ok) return ok;  // since it was prepared
  plan.lifecycle = ExecutionLifecycle::DISPATCHED;
  if (!replayable(plan.retry_class)) st_.dispatched_once.insert(plan.operation);
  return Result<void>();
}

Result<ExecutionResult> Coordinator::apply_result(const ResultMsg& msg) {
  std::lock_guard<std::mutex> lk(mu_);
  auto pit = st_.plans.find(msg.plan);
  if (pit == st_.plans.end()) return make_error("E_RESULT_PLAN", "result references unknown plan");
  ExecutionPlan& plan = pit->second;

  if (plan.lifecycle == ExecutionLifecycle::COMMITTED)
    return make_error("E_RESULT_DUP", "plan already committed (duplicate completion)");
  if (plan.lifecycle == ExecutionLifecycle::CANCELLED || plan.lifecycle == ExecutionLifecycle::FENCED ||
      plan.lifecycle == ExecutionLifecycle::SUPERSEDED)
    return make_error("E_RESULT_STALE", "completion after cancellation/supersession");
  if (plan.lifecycle != ExecutionLifecycle::DISPATCHED && plan.lifecycle != ExecutionLifecycle::RUNNING &&
      plan.lifecycle != ExecutionLifecycle::VERIFYING)
    return make_error("E_RESULT_STATE", "completion in unexpected plan state");

  // Current-authority validation against the live coordinator state BEFORE mutation.
  if (msg.epoch != st_.epoch)
    return make_error("E_RESULT_STALE", "completion carries a stale coordinator epoch");
  const auto tit = st_.targets.find(msg.target);
  if (tit != st_.targets.end() && tit->second.generation != msg.target_gen)
    return make_error("E_RESULT_STALE", "completion carries a stale target generation");
  const auto trt = st_.target_runtime.find(msg.target);
  if (trt != st_.target_runtime.end() && trt->second.owner_boot != msg.worker_boot)
    return make_error("E_RESULT_STALE", "completion carries a stale worker boot");

  // Authority validation BEFORE mutation.
  CompletionAuthority ca;
  ca.plan = msg.plan;
  ca.plan_generation = msg.plan_gen;
  ca.dispatch = msg.dispatch;
  ca.attempt = msg.attempt;
  ca.target = msg.target;
  ca.target_generation = msg.target_gen;
  ca.worker_boot = msg.worker_boot;
  ca.epoch = msg.epoch;
  ca.dataset_generation = msg.dataset_gen;
  ca.region_generation = msg.region_gen;
  ca.operation_generation = msg.operation_gen;
  ca.result_generation = msg.result_gen;
  auto stale = validate_completion_against_plan(ca, plan.authority);
  if (!stale.empty()) {
    std::string why;
    for (auto& s : stale) why += s.dimension + "; ";
    return make_error("E_RESULT_STALE", "stale completion authority: " + why);
  }
  if (!plan.dispatch_id.has_value() || plan.dispatch_id.value() != msg.dispatch)
    return make_error("E_DISPATCH_MISMATCH", "dispatch id mismatch");
  if (!plan.attempt_id.has_value() || plan.attempt_id.value() != msg.attempt)
    return make_error("E_ATTEMPT_MISMATCH", "attempt id mismatch");

  // The target has run on data that is no longer current: that is no result of the operation
  // any more, and the plan ends here.
  const auto evit = st_.data_evidence.find(plan.region);
  const auto dsit = st_.datasets.find(plan.dataset);
  const auto rgit = st_.regions.find(plan.region);
  if ((evit != st_.data_evidence.end() && (evit->second.dataset_generation != plan.dataset_generation ||
                                           evit->second.region_generation != plan.region_generation)) ||
      (dsit != st_.datasets.end() && dsit->second.generation != plan.dataset_generation) ||
      (rgit != st_.regions.end() && rgit->second.generation != plan.region_generation)) {
    plan.lifecycle = ExecutionLifecycle::SUPERSEDED;
    release_admission(st_, plan);
    st_.active_plans.erase(plan.operation);
    return make_error("E_RESULT_STALE", "the data moved to another generation during execution");
  }

  ExecutionResult res;
  res.sequence = st_.next_sequence++;
  res.id = ResultId::make();
  res.generation = msg.result_gen;
  res.plan = msg.plan;
  res.plan_generation = msg.plan_gen;
  res.dispatch = msg.dispatch;
  res.attempt = msg.attempt;
  res.target = msg.target;
  res.target_generation = msg.target_gen;
  res.worker_boot = msg.worker_boot;
  res.epoch = msg.epoch;
  res.dataset_generation = msg.dataset_gen;
  res.region_generation = msg.region_gen;
  res.operation_generation = msg.operation_gen;
  res.output_bytes = msg.output.size();
  res.note = msg.note;

  // OUTCOME_UNKNOWN: the target may have executed but completion was not confirmable. We must
  // not invent success or failure.
  if (msg.unknown) {
    res.ambiguous = true;
    res.verification = VerifyState::UNKNOWN;
    plan.lifecycle = ExecutionLifecycle::OUTCOME_UNKNOWN;
    release_admission(st_, plan);
    st_.active_plans.erase(plan.operation);
    st_.results[res.id] = res;
    return res;
  }

  // Integrity verification. A completion must not become authoritative if verification fails.
  auto digest = content_digest(std::span<const std::uint8_t>(msg.output.data(), msg.output.size()));
  bool intact = (to_hex(digest) == msg.output_digest);
  if (!intact) {
    res.verification = VerifyState::MISMATCH;
    res.output_digest = msg.output_digest;
    plan.lifecycle = ExecutionLifecycle::FAILED;
    release_admission(st_, plan);
    st_.active_plans.erase(plan.operation);
    st_.results[res.id] = res;
    return res;
  }

  res.verification = VerifyState::VERIFIED;
  res.output_digest = msg.output_digest;
  res.committed = true;
  plan.lifecycle = ExecutionLifecycle::COMMITTED;
  st_.active_plans.erase(plan.operation);
  st_.results[res.id] = res;
  release_admission(st_, plan);
  return res;
}

Result<void> Coordinator::begin_drain(const NearMemoryTargetId& target) {
  std::lock_guard<std::mutex> lk(mu_);
  auto trt = st_.target_runtime.find(target);
  if (trt == st_.target_runtime.end()) return make_error("E_TARGET_UNKNOWN", "target runtime not found");
  if (trt->second.lifecycle == TargetLifecycle::RETIRED || trt->second.lifecycle == TargetLifecycle::FAILED)
    return make_error("E_TARGET_STATE", "target is terminal");
  trt->second.lifecycle = TargetLifecycle::DRAINING;
  return Result<void>();
}

Result<void> Coordinator::cancel_plan(const ExecutionPlanId& plan_id) {
  std::lock_guard<std::mutex> lk(mu_);
  auto it = st_.plans.find(plan_id);
  if (it == st_.plans.end()) return make_error("E_PLAN_NOT_FOUND", "plan not found");
  ExecutionPlan& plan = it->second;
  if (plan_terminal(plan.lifecycle)) return make_error("E_PLAN_STATE", "plan is terminal; cannot cancel");
  release_admission(st_, plan);  // only what this plan holds (nothing if it never reserved)
  plan.lifecycle = ExecutionLifecycle::CANCELLED;
  st_.active_plans.erase(plan.operation);
  return Result<void>();
}

Result<void> Coordinator::fence_worker(const WorkerBootId& boot) {
  std::lock_guard<std::mutex> lk(mu_);
  end_boot_locked(boot);
  return Result<void>();
}

Result<void> Coordinator::on_worker_disconnected(const WorkerBootId& boot) {
  std::lock_guard<std::mutex> lk(mu_);
  for (auto& [wid, ws] : st_.workers) {
    (void)wid;
    if (ws.boot == boot) ws.connected = false;
  }
  end_boot_locked(boot);
  return Result<void>();
}

Result<void> Coordinator::retire_target(const NearMemoryTargetId& target) {
  std::lock_guard<std::mutex> lk(mu_);
  auto trt = st_.target_runtime.find(target);
  if (trt == st_.target_runtime.end()) return make_error("E_TARGET_UNKNOWN", "target runtime not found");
  trt->second.lifecycle = TargetLifecycle::RETIRED;
  trt->second.reachable = false;
  trt->second.dynamic_current = false;
  end_plans_locked(target);
  return Result<void>();
}

bool Coordinator::has_target(const NearMemoryTargetId& t) const {
  std::lock_guard<std::mutex> lk(mu_);
  return st_.targets.count(t) != 0;
}
bool Coordinator::has_operation(const OperationId& o) const {
  std::lock_guard<std::mutex> lk(mu_);
  return st_.operations.count(o) != 0;
}
bool Coordinator::has_plan(const ExecutionPlanId& p) const {
  std::lock_guard<std::mutex> lk(mu_);
  return st_.plans.count(p) != 0;
}
bool Coordinator::has_result(const ExecutionPlanId& p) const {
  std::lock_guard<std::mutex> lk(mu_);
  for (const auto& [rid, r] : st_.results) {
    (void)rid;
    if (r.plan == p) return true;
  }
  return false;
}
ExecutionResult Coordinator::result_of(const ExecutionPlanId& p) const {
  std::lock_guard<std::mutex> lk(mu_);
  for (const auto& [rid, r] : st_.results) {
    (void)rid;
    if (r.plan == p) return r;
  }
  return ExecutionResult{};
}
ExecutionLifecycle Coordinator::lifecycle_of(const ExecutionPlanId& p) const {
  std::lock_guard<std::mutex> lk(mu_);
  auto it = st_.plans.find(p);
  return it == st_.plans.end() ? ExecutionLifecycle::PLANNED : it->second.lifecycle;
}
NearMemoryTargetGeneration Coordinator::target_generation(const NearMemoryTargetId& t) const {
  std::lock_guard<std::mutex> lk(mu_);
  auto it = st_.targets.find(t);
  return it == st_.targets.end() ? NearMemoryTargetGeneration() : it->second.generation;
}
RuntimeState Coordinator::state() const {
  std::lock_guard<std::mutex> lk(mu_);
  return st_;
}

// ---------------------------------------------------------------------------
// Durable persistence encoding. Dynamic evidence (target_runtime, capabilities,
// data_evidence, worker sessions) is deliberately NOT persisted.
// ---------------------------------------------------------------------------
namespace {

void put_shape(ByteWriter& w, const DataShape& s) {
  put_enum(w, s.data_type);
  put_enum(w, s.layout);
  w.write_u64(s.element_count);
  w.write_u64(s.alignment);
}
bool get_shape(ByteReader& r, DataShape& s) {
  if (!get_enum(r, s.data_type) || !get_enum(r, s.layout)) return false;
  if (!r.read_u64(s.element_count) || !r.read_u64(s.alignment)) return false;
  return true;
}

void put_snapshot(ByteWriter& w, const AuthoritySnapshot& s) {
  put_gen(w, s.epoch);
  put_id(w, s.worker_boot);
  put_id(w, s.target);
  put_gen(w, s.target_generation);
  put_gen(w, s.memory_domain_generation);
  put_gen(w, s.dataset_generation);
  put_gen(w, s.region_generation);
  put_gen(w, s.operation_generation);
  put_bool(w, s.program_generation.has_value());
  if (s.program_generation.has_value()) put_gen(w, s.program_generation.value());
  put_gen(w, s.capability_generation);
  put_gen(w, s.policy_generation);
  put_gen(w, s.evidence_generation);
  put_gen(w, s.plan_generation);
}
bool get_snapshot(ByteReader& r, AuthoritySnapshot& s) {
  if (!get_gen(r, s.epoch) || !get_id(r, s.worker_boot) || !get_id(r, s.target)) return false;
  if (!get_gen(r, s.target_generation) || !get_gen(r, s.memory_domain_generation)) return false;
  if (!get_gen(r, s.dataset_generation) || !get_gen(r, s.region_generation)) return false;
  if (!get_gen(r, s.operation_generation)) return false;
  bool has_prog = false;
  if (!get_bool(r, has_prog)) return false;
  if (has_prog) {
    ProgramGeneration pg;
    if (!get_gen(r, pg)) return false;
    s.program_generation = pg;
  }
  if (!get_gen(r, s.capability_generation) || !get_gen(r, s.policy_generation)) return false;
  if (!get_gen(r, s.evidence_generation) || !get_gen(r, s.plan_generation)) return false;
  return true;
}

std::size_t bounded(std::size_t n) { return n > kMaxPersistCount ? kMaxPersistCount : n; }

// Writes the record count and then exactly that many records (at most kMaxPersistCount).
template <class Map, class Put>
void put_records(ByteWriter& w, const Map& m, Put put) {
  std::size_t n = bounded(m.size());
  w.write_u64(n);
  for (const auto& [id, v] : m) {
    (void)id;
    if (n-- == 0) break;
    put(v);
  }
}

// Writes a per-record list: at most kMaxPersistList entries, preceded by their count. A list of
// enumerators says which there are, so each is written once.
template <class T, class Put>
void put_list(ByteWriter& w, const std::vector<T>& list, Put put) {
  std::vector<T> once;
  for (const T& v : list) {
    if constexpr (std::is_enum_v<T>) {
      if (std::find(once.begin(), once.end(), v) != once.end()) continue;
    }
    once.push_back(v);
  }
  const std::size_t n = std::min(once.size(), kMaxPersistList);
  w.write_u64(n);
  for (std::size_t i = 0; i < n; ++i) put(once[i]);
}

// The bounded history: the latest records, by identity.
template <class Map>
Map latest(const Map& m) {
  if (m.size() <= kMaxPersistCount) return m;
  std::vector<std::pair<std::uint64_t, typename Map::key_type>> order;
  for (const auto& [id, v] : m) order.emplace_back(v.sequence, id);
  std::nth_element(order.begin(), order.begin() + kMaxPersistCount, order.end(), std::greater<>());
  Map out;
  for (std::size_t i = 0; i < kMaxPersistCount; ++i) out.emplace(order[i].second, m.at(order[i].second));
  return out;
}

template <class T>
void put_ids(ByteWriter& w, const std::set<Id<T>>& ids) {
  w.write_u64(ids.size());
  for (const auto& id : ids) put_id(w, id);
}
template <class T>
bool get_ids(ByteReader& r, std::set<Id<T>>& ids) {
  std::uint64_t n = 0;
  if (!r.read_u64(n) || n > kMaxPersistIds) return false;
  for (; n > 0; --n) {
    Id<T> id;
    if (!get_id(r, id) || id.is_null() || !ids.insert(id).second) return false;
  }
  return true;
}

void encode_state(const RuntimeState& full, ByteWriter& w) {
  RuntimeState st = full;
  st.plans = latest(full.plans);
  st.results = latest(full.results);
  put_id(w, st.coordinator_id);
  put_gen(w, st.epoch);

  put_records(w, st.memory_domains, [&](const auto& v) {
    put_id(w, v.id); put_gen(w, v.generation); w.write_string(v.name); put_bool(w, v.durable);
  });
  put_records(w, st.datasets, [&](const auto& v) {
    put_id(w, v.id); put_gen(w, v.generation); w.write_string(v.name); w.write_string(v.producer); put_bool(w, v.durable);
  });
  put_records(w, st.regions, [&](const auto& v) {
    put_id(w, v.id); put_gen(w, v.generation); put_id(w, v.dataset); put_gen(w, v.dataset_generation);
    put_id(w, v.memory_domain); w.write_u64(v.window.offset); w.write_u64(v.window.length);
    put_shape(w, v.shape); put_enum(w, v.integrity); put_bool(w, v.durable);
  });
  put_records(w, st.programs, [&](const auto& v) {
    put_id(w, v.id); put_gen(w, v.generation); w.write_string(v.name);
    put_enum(w, v.op_class); put_enum(w, v.target_kind); w.write_string(v.digest);
    put_list(w, v.data_types, [&](const auto& dt) { put_enum(w, dt); });
    put_list(w, v.layouts, [&](const auto& l) { put_enum(w, l); });
    w.write_u64(v.workspace_bytes); put_enum(w, v.lifecycle); put_bool(w, v.predefined); put_bool(w, v.validated);
  });
  put_records(w, st.policies, [&](const auto& v) {
    put_id(w, v.id); put_gen(w, v.generation); w.write_string(v.name); put_enum(w, v.outcome);
    put_list(w, v.permitted_fallbacks, [&](const auto& d) { put_enum(w, d); });
    w.write_f64(v.required_confidence); w.write_f64(v.near_memory_bias);
    put_bool(w, v.reject_on_stale); w.write_u64(v.max_near_memory_input_bytes); put_bool(w, v.require_verification);
  });
  put_records(w, st.operations, [&](const auto& v) {
    put_id(w, v.id); put_gen(w, v.generation); put_enum(w, v.op_class);
    put_id(w, v.dataset); put_gen(w, v.dataset_generation);
    put_id(w, v.region); put_gen(w, v.region_generation);
    put_shape(w, v.shape); w.write_u64(v.input_bytes); w.write_u64(v.output_bytes); w.write_u64(v.workspace_bytes);
    put_enum(w, v.output_data_type); put_bool(w, v.determinism_required);
    w.write_u64(v.max_tolerated_latency_ns); w.write_u64(v.required_throughput_bps);
    put_enum(w, v.integrity); put_enum(w, v.retry_class);
    put_id(w, v.policy); put_gen(w, v.policy_generation);
    put_bool(w, v.program.has_value());
    if (v.program.has_value()) { put_id(w, v.program.value()); put_gen(w, v.program_generation.value()); }
    w.write_string(v.description);
  });
  put_records(w, st.targets, [&](const auto& v) {
    put_id(w, v.id); put_gen(w, v.generation); put_enum(w, v.provider); put_enum(w, v.kind);
    w.write_string(v.name); w.write_string(v.description); put_id(w, v.failure_domain);
    put_list(w, v.memory_domains, [&](const auto& m) { put_id(w, m); });
    put_list(w, v.supported_ops, [&](const auto& o) { put_enum(w, o); });
    put_list(w, v.supported_data_types, [&](const auto& d) { put_enum(w, d); });
    put_list(w, v.supported_layouts, [&](const auto& l) { put_enum(w, l); });
    w.write_u64(v.max_input_bytes); w.write_u64(v.alignment_constraint); w.write_u32(v.concurrency_capacity);
    w.write_u64(v.queue_depth); w.write_u64(v.workspace_bytes); put_enum(w, v.access_semantics);
    put_bool(w, v.requires_staging); put_bool(w, v.synthetic); put_bool(w, v.supports_verification);
    put_bool(w, v.supports_cancellation); put_bool(w, v.supports_drain); w.write_string(v.authority_owner);
  });
  // Bounded plan/result history.
  put_records(w, st.plans, [&](const auto& v) {
    put_id(w, v.id); put_gen(w, v.generation); put_snapshot(w, v.authority.snapshot);
    put_id(w, v.target); put_gen(w, v.target_generation); put_id(w, v.operation);
    put_enum(w, v.op_class); put_id(w, v.dataset); put_gen(w, v.dataset_generation);
    put_id(w, v.region); put_gen(w, v.region_generation); put_enum(w, v.lifecycle);
    w.write_u64(v.reserved_slots); w.write_u64(v.reserved_workspace);
    put_bool(w, v.dispatch_id.has_value());
    if (v.dispatch_id.has_value()) put_id(w, v.dispatch_id.value());
    put_bool(w, v.attempt_id.has_value());
    if (v.attempt_id.has_value()) put_id(w, v.attempt_id.value());
    put_enum(w, v.retry_class); put_enum(w, v.decision);
    put_list(w, v.notes, [&](const auto& n) { w.write_string(n); });
  });
  put_records(w, st.results, [&](const auto& v) {
    put_id(w, v.id); put_gen(w, v.generation); put_id(w, v.plan); put_gen(w, v.plan_generation);
    put_id(w, v.dispatch); put_id(w, v.attempt); put_id(w, v.target); put_gen(w, v.target_generation);
    put_id(w, v.worker_boot); put_gen(w, v.epoch); put_gen(w, v.dataset_generation);
    put_gen(w, v.region_generation); put_gen(w, v.operation_generation);
    put_enum(w, v.verification); w.write_string(v.output_digest); w.write_u64(v.output_bytes);
    put_bool(w, v.committed); put_bool(w, v.ambiguous); w.write_string(v.note);
  });
  // Format version 2.
  w.write_u32(kStateV2);
  std::vector<const TargetRuntime*> withdrawn;
  for (const auto& [id, rt] : st.target_runtime)
    if (withdrawn_target(rt.lifecycle) && st.targets.count(id)) withdrawn.push_back(&rt);
  w.write_u64(withdrawn.size());
  for (const TargetRuntime* rt : withdrawn) { put_id(w, rt->id); put_enum(w, rt->lifecycle); }
  put_ids(w, st.dispatched_once);
  w.write_u64(st.next_sequence);
  for (const auto& [id, v] : st.plans) { (void)id; w.write_u64(v.sequence); }
  for (const auto& [id, v] : st.results) { (void)id; w.write_u64(v.sequence); }
}

// Records that can describe one coordinator: identities are set and references resolve where
// the runtime relies on them.
template <class Map>
bool identities_set(const Map& m) {
  for (const auto& [id, v] : m)
    if (id.is_null() || v.generation.is_null()) return false;
  return true;
}
bool consistent(const RuntimeState& st) {
  if (!identities_set(st.memory_domains) || !identities_set(st.datasets) || !identities_set(st.regions) ||
      !identities_set(st.programs) || !identities_set(st.policies) || !identities_set(st.operations) ||
      !identities_set(st.targets) || !identities_set(st.plans) || !identities_set(st.results)) return false;
  for (const auto& [id, p] : st.policies) {
    (void)id;
    if (!(p.required_confidence >= 0.0 && p.required_confidence <= 1.0) || !std::isfinite(p.near_memory_bias)) return false;
  }
  for (const auto& [id, op] : st.operations) {
    (void)id;
    if (op.program.has_value() && op.program_generation.value_or(ProgramGeneration()).is_null()) return false;
  }
  return st.policies.count(PolicyId(1)) != 0;  // the built-in default
}

bool decode_state(RuntimeState& st, ByteReader& r) {
  if (!get_id(r, st.coordinator_id) || !get_gen(r, st.epoch)) return false;
  if (st.epoch.is_null() || st.epoch.value() == UINT64_MAX) return false;
  std::uint64_t n = 0;
  if (!r.read_u64(n) || n > kMaxPersistCount) return false;
  for (std::uint64_t i = 0; i < n; ++i) { MemoryDomainDescriptor v; if (!get_id(r, v.id) || !get_gen(r, v.generation) || !r.read_string(v.name) || !get_bool(r, v.durable)) return false; if (!st.memory_domains.emplace(v.id, v).second) return false; }
  if (!r.read_u64(n) || n > kMaxPersistCount) return false;
  for (std::uint64_t i = 0; i < n; ++i) { DatasetDescriptor v; if (!get_id(r, v.id) || !get_gen(r, v.generation) || !r.read_string(v.name) || !r.read_string(v.producer) || !get_bool(r, v.durable)) return false; if (!st.datasets.emplace(v.id, v).second) return false; }
  if (!r.read_u64(n) || n > kMaxPersistCount) return false;
  for (std::uint64_t i = 0; i < n; ++i) { DataRegionDescriptor v; std::uint64_t o=0,l=0; if (!get_id(r, v.id) || !get_gen(r, v.generation) || !get_id(r, v.dataset) || !get_gen(r, v.dataset_generation) || !get_id(r, v.memory_domain) || !r.read_u64(o) || !r.read_u64(l) || !get_shape(r, v.shape) || !get_enum(r, v.integrity) || !get_bool(r, v.durable)) return false; v.window.offset = o; v.window.length = l; if (!st.regions.emplace(v.id, v).second) return false; }
  if (!r.read_u64(n) || n > kMaxPersistCount) return false;
  for (std::uint64_t i = 0; i < n; ++i) { Program v; std::uint64_t ndt=0,nl=0; if (!get_id(r, v.id) || !get_gen(r, v.generation) || !r.read_string(v.name) || !get_enum(r, v.op_class) || !get_enum(r, v.target_kind) || !r.read_string(v.digest) || !r.read_u64(ndt)) return false; if (ndt > kMaxPersistList) return false; for (std::uint64_t j=0;j<ndt;++j){ DataType dt; if(!get_enum(r,dt)) return false; v.data_types.push_back(dt);} if(!r.read_u64(nl)) return false; if (nl > kMaxPersistList) return false; for (std::uint64_t j=0;j<nl;++j){ Layout l; if(!get_enum(r,l)) return false; v.layouts.push_back(l);} if(!r.read_u64(v.workspace_bytes)||!get_enum(r,v.lifecycle)||!get_bool(r,v.predefined)||!get_bool(r,v.validated)) return false; if (!st.programs.emplace(v.id, v).second) return false; }
  if (!r.read_u64(n) || n > kMaxPersistCount) return false;
  for (std::uint64_t i = 0; i < n; ++i) { Policy v; std::uint64_t nf=0; if (!get_id(r, v.id) || !get_gen(r, v.generation) || !r.read_string(v.name) || !get_enum(r, v.outcome) || !r.read_u64(nf)) return false; if (nf > kMaxPersistList) return false; for (std::uint64_t j=0;j<nf;++j){ Decision d; if(!get_enum(r,d)) return false; v.permitted_fallbacks.push_back(d);} if(!r.read_f64(v.required_confidence)||!r.read_f64(v.near_memory_bias)||!get_bool(r,v.reject_on_stale)||!r.read_u64(v.max_near_memory_input_bytes)||!get_bool(r,v.require_verification)) return false; if (!st.policies.emplace(v.id, v).second) return false; }
  if (!r.read_u64(n) || n > kMaxPersistCount) return false;
  for (std::uint64_t i = 0; i < n; ++i) { OperationSpec v; bool has_prog=false; if (!get_id(r, v.id) || !get_gen(r, v.generation) || !get_enum(r, v.op_class) || !get_id(r, v.dataset) || !get_gen(r, v.dataset_generation) || !get_id(r, v.region) || !get_gen(r, v.region_generation) || !get_shape(r, v.shape) || !r.read_u64(v.input_bytes) || !r.read_u64(v.output_bytes) || !r.read_u64(v.workspace_bytes) || !get_enum(r, v.output_data_type) || !get_bool(r, v.determinism_required) || !r.read_u64(v.max_tolerated_latency_ns) || !r.read_u64(v.required_throughput_bps) || !get_enum(r, v.integrity) || !get_enum(r, v.retry_class) || !get_id(r, v.policy) || !get_gen(r, v.policy_generation) || !get_bool(r, has_prog)) return false; if (has_prog) { KernelOrProgramId pid; ProgramGeneration pg; if (!get_id(r, pid) || !get_gen(r, pg)) return false; v.program = pid; v.program_generation = pg; } if (!r.read_string(v.description)) return false; if (!st.operations.emplace(v.id, v).second) return false; }
  if (!r.read_u64(n) || n > kMaxPersistCount) return false;
  for (std::uint64_t i = 0; i < n; ++i) { TargetDefinition v; std::uint64_t nid=0,no=0,ndt=0,nl=0; if (!get_id(r, v.id) || !get_gen(r, v.generation) || !get_enum(r, v.provider) || !get_enum(r, v.kind) || !r.read_string(v.name) || !r.read_string(v.description) || !get_id(r, v.failure_domain) || !r.read_u64(nid)) return false; if (nid > kMaxPersistList) return false; for (std::uint64_t j=0;j<nid;++j){ MemoryDomainId m; if(!get_id(r,m)) return false; v.memory_domains.push_back(m);} if(!r.read_u64(no)) return false; if (no > kMaxPersistList) return false; for (std::uint64_t j=0;j<no;++j){ OperationClass o; if(!get_enum(r,o)) return false; v.supported_ops.push_back(o);} if(!r.read_u64(ndt)) return false; if (ndt > kMaxPersistList) return false; for (std::uint64_t j=0;j<ndt;++j){ DataType d; if(!get_enum(r,d)) return false; v.supported_data_types.push_back(d);} if(!r.read_u64(nl)) return false; if (nl > kMaxPersistList) return false; for (std::uint64_t j=0;j<nl;++j){ Layout l; if(!get_enum(r,l)) return false; v.supported_layouts.push_back(l);} std::uint32_t cc=0; if(!r.read_u64(v.max_input_bytes)||!r.read_u64(v.alignment_constraint)||!r.read_u32(cc)||!r.read_u64(v.queue_depth)||!r.read_u64(v.workspace_bytes)||!get_enum(r,v.access_semantics)||!get_bool(r,v.requires_staging)||!get_bool(r,v.synthetic)||!get_bool(r,v.supports_verification)||!get_bool(r,v.supports_cancellation)||!get_bool(r,v.supports_drain)||!r.read_string(v.authority_owner)) return false; v.concurrency_capacity = cc; if (!st.targets.emplace(v.id, v).second) return false; }
  if (!r.read_u64(n) || n > kMaxPersistCount) return false;
  for (std::uint64_t i = 0; i < n; ++i) { ExecutionPlan v; bool hasd=false,hasa=false; std::uint64_t nnotes=0; if (!get_id(r, v.id) || !get_gen(r, v.generation) || !get_snapshot(r, v.authority.snapshot) || !get_id(r, v.target) || !get_gen(r, v.target_generation) || !get_id(r, v.operation) || !get_enum(r, v.op_class) || !get_id(r, v.dataset) || !get_gen(r, v.dataset_generation) || !get_id(r, v.region) || !get_gen(r, v.region_generation) || !get_enum(r, v.lifecycle) || !r.read_u64(v.reserved_slots) || !r.read_u64(v.reserved_workspace) || !get_bool(r, hasd)) return false; if (hasd) { DispatchId d; if (!get_id(r, d)) return false; v.dispatch_id = d; } if (!get_bool(r, hasa)) return false; if (hasa) { AttemptId a; if (!get_id(r, a)) return false; v.attempt_id = a; } if (!get_enum(r, v.retry_class) || !get_enum(r, v.decision) || !r.read_u64(nnotes)) return false; v.authority.plan = v.id; v.authority.plan_generation = v.generation; if (nnotes > kMaxPersistList) return false; for (std::uint64_t j=0;j<nnotes;++j){ std::string s; if(!r.read_string(s)) return false; v.notes.push_back(s);} if (!st.plans.emplace(v.id, v).second) return false; }
  if (!r.read_u64(n) || n > kMaxPersistCount) return false;
  for (std::uint64_t i = 0; i < n; ++i) { ExecutionResult v; if (!get_id(r, v.id) || !get_gen(r, v.generation) || !get_id(r, v.plan) || !get_gen(r, v.plan_generation) || !get_id(r, v.dispatch) || !get_id(r, v.attempt) || !get_id(r, v.target) || !get_gen(r, v.target_generation) || !get_id(r, v.worker_boot) || !get_gen(r, v.epoch) || !get_gen(r, v.dataset_generation) || !get_gen(r, v.region_generation) || !get_gen(r, v.operation_generation) || !get_enum(r, v.verification) || !r.read_string(v.output_digest) || !r.read_u64(v.output_bytes) || !get_bool(r, v.committed) || !get_bool(r, v.ambiguous) || !r.read_string(v.note)) return false; if (!st.results.emplace(v.id, v).second) return false; }
  if (r.at_end()) {
    // Version 1: the order is not known, and what was dispatched follows from the plans.
    for (auto& [id, v] : st.plans) {
      (void)id;
      v.sequence = st.next_sequence++;
      if (v.dispatch_id.has_value() && !replayable(v.retry_class)) st.dispatched_once.insert(v.operation);
    }
    for (auto& [id, v] : st.results) { (void)id; v.sequence = st.next_sequence++; }
    return consistent(st);
  }
  std::uint32_t marker = 0;
  if (!r.read_u32(marker) || marker != kStateV2) return false;
  if (!r.read_u64(n) || n > kMaxPersistIds) return false;
  for (std::uint64_t i = 0; i < n; ++i) {
    TargetRuntime v;
    if (!get_id(r, v.id) || !get_enum(r, v.lifecycle) || !withdrawn_target(v.lifecycle)) return false;
    if (!st.target_runtime.emplace(v.id, v).second) return false;
  }
  if (!get_ids(r, st.dispatched_once) || !r.read_u64(st.next_sequence)) return false;
  for (auto& [id, v] : st.plans) { (void)id; if (!r.read_u64(v.sequence)) return false; }
  for (auto& [id, v] : st.results) { (void)id; if (!r.read_u64(v.sequence)) return false; }
  return consistent(st);
}

}  // namespace

Result<void> Coordinator::save(const std::filesystem::path& path) const {
  std::lock_guard<std::mutex> saving(save_mu_);
  RuntimeState copy;
  {
    std::lock_guard<std::mutex> lk(mu_);
    copy = st_;
  }
  PersistentStore store;
  return store.save(path, [&copy](ByteWriter& w) { encode_state(copy, w); },
                    [](ByteReader& r) { RuntimeState check; return decode_state(check, r); });
}

Result<void> Coordinator::load(const std::filesystem::path& path) {
  PersistentStore store;
  RuntimeState loaded;
  auto res = store.load(path, [&loaded](ByteReader& r) { return decode_state(loaded, r); });
  if (!res) return res.error();

  {
    std::lock_guard<std::mutex> lk(mu_);
    // Conservative recovery: advance the epoch and invalidate all dynamic authority.
    loaded.epoch = CoordinatorEpoch(std::max(st_.epoch.value(), loaded.epoch.value() + 1));
    loaded.ended_boots = std::move(st_.ended_boots);
    st_ = std::move(loaded);
    // Targets are known, but no worker has shown them yet; what was withdrawn stays so. The
    // file bounds the targets, so one that it left out has no state either.
    for (const auto& [tid, def] : st_.targets) {
      (void)def;
      TargetRuntime& rt = st_.target_runtime[tid];
      rt.id = tid;
      revalidate_target(rt);
    }
    std::erase_if(st_.target_runtime, [this](const auto& e) { return st_.targets.count(e.first) == 0; });
    for (auto& [pid, plan] : st_.plans) {
      (void)pid;
      if (!plan_terminal(plan.lifecycle)) end_plan(st_, plan, ExecutionLifecycle::SUPERSEDED);
      plan.reserved_slots = 0;  // admission is not persisted
      plan.reserved_workspace = 0;
    }
    rebuild_active_plans_locked();
    st_.reservations.clear();
    st_.workers.clear();
  }
  return Result<void>();
}

std::string Coordinator::inspect_text() const {
  std::lock_guard<std::mutex> lk(mu_);
  std::string out;
  out += "coordinator=" + std::to_string(st_.coordinator_id.value()) + " epoch=" + std::to_string(st_.epoch.value()) + "\n";
  out += "memory_domains=" + std::to_string(st_.memory_domains.size()) +
         " datasets=" + std::to_string(st_.datasets.size()) +
         " regions=" + std::to_string(st_.regions.size()) +
         " targets=" + std::to_string(st_.targets.size()) +
         " operations=" + std::to_string(st_.operations.size()) +
         " plans=" + std::to_string(st_.plans.size()) +
         " results=" + std::to_string(st_.results.size()) + "\n";
  for (const auto& [tid, def] : st_.targets) {
    const auto trt = st_.target_runtime.find(tid);
    TargetRuntime rt;
    if (trt != st_.target_runtime.end()) rt = trt->second;
    std::string cls;
    if (def.synthetic) cls = "SYNTHETIC";
    else if (rt.dynamic_current && rt.reachable) cls = "REAL";
    else if (def.kind == TargetKind::HOST_CPU_LOCAL) cls = "REAL";
    else cls = "UNKNOWN";
    out += "  target " + std::to_string(tid.value()) + " gen=" + std::to_string(def.generation.value()) +
           " kind=" + to_string(def.kind) + " provider=" + to_string(def.provider) + " class=" + cls +
           " lifecycle=" + to_string(rt.lifecycle) + " reachable=" + (rt.reachable ? "yes" : "no") + "\n";
  }
  return out;
}

}  // namespace nmc
