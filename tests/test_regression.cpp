// Regression tests: admission accounting, admission gating, plan lifecycle on epoch advance and
// restart, persistence bounds, protocol decoding bounds/enums, and target generation order.
#include "nmc/coordinator.hpp"
#include "nmc/digest.hpp"
#include "test_framework.hpp"

#include <filesystem>
#include <optional>

using namespace nmc;

namespace {
constexpr std::uint64_t kGiB = 1024ull * 1024 * 1024;
const std::filesystem::path kTmp = std::filesystem::temp_directory_path() / "nmc_regression_test.bin";

struct Ctx {
  Coordinator c;
  NearMemoryTargetId target = NearMemoryTargetId::make();
  WorkerBootId boot = WorkerBootId::make();
  WorkerId worker = WorkerId::make();
  MemoryDomainId domain = MemoryDomainId::make();
  DatasetId dataset = DatasetId::make();
  DataRegionId region = DataRegionId::make();

  explicit Ctx(std::uint32_t concurrency = 2) {
    c.bind_worker_session(worker, boot, "worker-A");
    MemoryDomainDescriptor md; md.id = domain; md.generation = MemoryDomainGeneration(1); md.name = "md";
    c.register_memory_domain(md);
    DatasetDescriptor ds; ds.id = dataset; ds.generation = DatasetGeneration(1); ds.name = "ds";
    c.register_dataset(ds);
    DataRegionDescriptor rg; rg.id = region; rg.generation = DataRegionGeneration(1);
    rg.dataset = dataset; rg.dataset_generation = DatasetGeneration(1); rg.memory_domain = domain;
    rg.window = {0, 64}; rg.shape = DataShape{1'000'000, DataType::U8, Layout::CONTIGUOUS, 1};
    c.register_region(rg);
    register_target(NearMemoryTargetGeneration(1), concurrency);
    publish_capability(CapabilityGeneration(1));
    publish_data(WorkerBootId());
    heartbeat(TargetLifecycle::READY, true);
  }

  Result<void> register_target(NearMemoryTargetGeneration gen, std::uint32_t concurrency = 2) {
    RegisterTargetMsg rt;
    rt.target = target; rt.generation = gen;
    rt.provider = ProviderKind::SYNTHETIC; rt.kind = TargetKind::MEMORY_SIDE_PROCESSOR;
    rt.synthetic = true; rt.name = "syn";
    rt.ops = {OperationClass::SUM}; rt.data_types = {DataType::U8}; rt.layouts = {Layout::CONTIGUOUS};
    rt.max_input_bytes = 16 * kGiB; rt.alignment = 1; rt.concurrency = concurrency;
    rt.workspace = 1 << 20; rt.owner_boot = boot;
    return c.apply_register_target(rt);
  }
  Result<void> publish_capability(CapabilityGeneration gen) {
    CapabilityMsg cap;
    cap.target = target; cap.generation = gen; cap.evidence_generation = EvidenceGeneration(gen.value());
    cap.entries = {{"operation:SUM", CapabilityState::SUPPORTED}};
    return c.apply_capability(cap);
  }
  Result<void> publish_data(WorkerBootId publisher) {
    DataEvidenceMsg ev;
    ev.region = region; ev.region_generation = DataRegionGeneration(1);
    ev.dataset = dataset; ev.dataset_generation = DatasetGeneration(1);
    ev.memory_domain = domain; ev.memory_domain_generation = MemoryDomainGeneration(1);
    ev.present = true; ev.current = true; ev.reachable = true; ev.publisher = publisher;
    return c.apply_data_evidence(ev);
  }
  Result<void> heartbeat(TargetLifecycle lifecycle, bool reachable) {
    HeartbeatMsg hb;
    hb.target = target; hb.lifecycle = lifecycle; hb.reachable = reachable;
    hb.latency_ns = 12'000'000; hb.throughput_bps = 100 * kGiB; hb.confidence = 0.95;
    return c.apply_heartbeat(hb);
  }
  OperationId make_op() {
    OperationSpec op;
    op.id = OperationId::make(); op.generation = OperationGeneration(1);
    op.op_class = OperationClass::SUM;
    op.dataset = dataset; op.dataset_generation = DatasetGeneration(1);
    op.region = region; op.region_generation = DataRegionGeneration(1);
    op.shape = DataShape{8 * kGiB, DataType::U8, Layout::CONTIGUOUS, 1};
    op.input_bytes = 8 * kGiB; op.output_bytes = 64; op.output_data_type = DataType::U64;
    op.integrity = IntegrityRequirement::CHECKED; op.retry_class = RetryClass::REPLAY_SAFE;
    op.policy = PolicyId(1); op.policy_generation = PolicyGeneration(1);
    c.create_operation(op);
    return op.id;
  }
  std::optional<ExecutionPlanId> plan_created(OperationId op) {
    auto out = c.plan(op);
    if (!out || !out.value().created) return std::nullopt;
    return out.value().plan.id;
  }
  // Plan and reserve; nullopt when either step fails.
  std::optional<ExecutionPlanId> plan_and_reserve(OperationId op) {
    auto p = plan_created(op);
    if (!p || !c.reserve(*p)) return std::nullopt;
    return p;
  }
  std::optional<DispatchMsg> dispatch(ExecutionPlanId p) {
    DispatchId d = DispatchId::make(); AttemptId a = AttemptId::make();
    auto dop = c.prepare_dispatch(p, d, a);
    if (!dop || !c.confirm_dispatched(p, d)) return std::nullopt;
    return dop.value().message;
  }
  std::uint64_t slots() const {
    auto st = c.state();
    auto it = st.reservations.find(target);
    return it == st.reservations.end() ? 0 : it->second.reserved_slots;
  }
  TargetLifecycle lifecycle() const {
    auto st = c.state();
    auto it = st.target_runtime.find(target);
    return it == st.target_runtime.end() ? TargetLifecycle::DISCOVERED : it->second.lifecycle;
  }
};

ResultMsg result_for(const DispatchMsg& msg, bool intact, bool unknown) {
  BackendRequest req{msg.op_class, msg.data_type,
                     std::span<const std::uint8_t>(msg.payload.data(), msg.payload.size()), msg.payload.size()};
  auto r = host_local_execute(req);
  ResultMsg rm;
  rm.plan = msg.plan; rm.plan_gen = msg.plan_gen; rm.dispatch = msg.dispatch; rm.attempt = msg.attempt;
  rm.target = msg.target; rm.target_gen = msg.target_gen; rm.worker_boot = msg.worker_boot;
  rm.epoch = msg.epoch; rm.dataset_gen = msg.dataset_gen; rm.region_gen = msg.region_gen;
  rm.operation_gen = msg.operation_gen; rm.result_gen = ResultGeneration(1);
  rm.output = r.output;
  rm.output_digest = intact ? to_hex(r.digest) : std::string("not-the-digest");
  rm.unknown = unknown;
  return rm;
}

OperationSpec plain_op(DatasetId ds, DataRegionId rg) {
  OperationSpec op;
  op.id = OperationId::make(); op.generation = OperationGeneration(1);
  op.op_class = OperationClass::SUM; op.dataset = ds; op.dataset_generation = DatasetGeneration(1);
  op.region = rg; op.region_generation = DataRegionGeneration(1);
  op.shape = DataShape{4096, DataType::U8, Layout::CONTIGUOUS, 1};
  op.input_bytes = 4096; op.output_bytes = 8; op.output_data_type = DataType::U64;
  op.policy = PolicyId(1); op.policy_generation = PolicyGeneration(1);
  return op;
}
}  // namespace

// Cancelling a plan that never reserved must not free another plan's admission slot.
NMC_TEST(cancel_of_unreserved_plan_keeps_other_reservations) {
  Ctx t(2);
  CHECK(t.plan_and_reserve(t.make_op()).has_value());
  CHECK(t.plan_and_reserve(t.make_op()).has_value());
  CHECK_EQ(t.slots(), 2u);
  auto p3 = t.plan_created(t.make_op());
  CHECK(p3.has_value());
  if (p3) CHECK(t.c.cancel_plan(*p3).has_value());
  CHECK_EQ(t.slots(), 2u);
  auto p4 = t.plan_created(t.make_op());
  CHECK(p4.has_value());
  if (p4) CHECK(!t.c.reserve(*p4).has_value());  // capacity 2 is already admitted
}

// A failed verification and a worker-reported unknown outcome end the execution: the
// admission they held is returned.
NMC_TEST(failed_and_unknown_results_release_admission) {
  Ctx t(2);
  auto p1 = t.plan_and_reserve(t.make_op());
  auto p2 = t.plan_and_reserve(t.make_op());
  CHECK(p1.has_value() && p2.has_value());
  if (!p1 || !p2) return;
  auto m1 = t.dispatch(*p1);
  auto m2 = t.dispatch(*p2);
  CHECK(m1.has_value() && m2.has_value());
  if (!m1 || !m2) return;
  auto r1 = t.c.apply_result(result_for(*m1, /*intact=*/false, /*unknown=*/false));
  CHECK(r1.has_value() && r1.value().verification == VerifyState::MISMATCH);
  auto r2 = t.c.apply_result(result_for(*m2, /*intact=*/true, /*unknown=*/true));
  CHECK(r2.has_value() && r2.value().ambiguous);
  CHECK(t.c.lifecycle_of(*p1) == ExecutionLifecycle::FAILED);
  CHECK(t.c.lifecycle_of(*p2) == ExecutionLifecycle::OUTCOME_UNKNOWN);
  CHECK_EQ(t.slots(), 0u);
  CHECK(t.plan_and_reserve(t.make_op()).has_value());
}

// A plan found stale at dispatch returns its admission and leaves the active-plan index, so
// the operation can be planned again under current authority.
NMC_TEST(plan_superseded_at_dispatch_is_released) {
  Ctx t(1);
  OperationId op = t.make_op();
  auto p = t.plan_and_reserve(op);
  CHECK(p.has_value());
  if (!p) return;
  CHECK(t.publish_capability(CapabilityGeneration(2)).has_value());  // capability generation moves
  DispatchId d = DispatchId::make(); AttemptId a = AttemptId::make();
  CHECK(!t.c.prepare_dispatch(*p, d, a).has_value());
  CHECK(t.c.lifecycle_of(*p) == ExecutionLifecycle::SUPERSEDED);
  CHECK_EQ(t.slots(), 0u);
  auto again = t.c.plan(op);
  CHECK(again.has_value() && again.value().created);
  if (again && again.value().created) CHECK(t.c.reserve(again.value().plan.id).has_value());
}

// Fencing, retirement and epoch advance end reserved plans and return their admission.
NMC_TEST(fence_retire_and_epoch_release_admission) {
  {
    Ctx t(1);
    CHECK(t.plan_and_reserve(t.make_op()).has_value());
    CHECK(t.c.fence_worker(t.boot).has_value());
    CHECK_EQ(t.slots(), 0u);
  }
  {
    Ctx t(1);
    CHECK(t.plan_and_reserve(t.make_op()).has_value());
    CHECK(t.c.retire_target(t.target).has_value());
    CHECK_EQ(t.slots(), 0u);
  }
  {
    Ctx t(1);
    CHECK(t.plan_and_reserve(t.make_op()).has_value());
    t.c.advance_epoch();
    CHECK_EQ(t.slots(), 0u);
    // Revalidated under the new epoch, the single-slot target admits again.
    CHECK(t.publish_capability(CapabilityGeneration(1)).has_value());
    CHECK(t.publish_data(WorkerBootId()).has_value());
    CHECK(t.heartbeat(TargetLifecycle::READY, true).has_value());
    CHECK(t.plan_and_reserve(t.make_op()).has_value());
  }
}

// Admission refuses a target that reports itself failed, offline or unreachable.
NMC_TEST(reserve_refuses_failed_offline_or_unreachable_target) {
  for (TargetLifecycle lc : {TargetLifecycle::FAILED, TargetLifecycle::OFFLINE}) {
    Ctx t;
    auto p = t.plan_created(t.make_op());
    CHECK(p.has_value());
    CHECK(t.heartbeat(lc, true).has_value());
    if (p) CHECK(!t.c.reserve(*p).has_value());
  }
  Ctx t;
  auto p = t.plan_created(t.make_op());
  CHECK(p.has_value());
  CHECK(t.heartbeat(TargetLifecycle::READY, false).has_value());
  if (p) CHECK(!t.c.reserve(*p).has_value());
}

// A worker heartbeat does not end a coordinator-initiated drain.
NMC_TEST(heartbeat_does_not_end_drain) {
  Ctx t;
  CHECK(t.c.begin_drain(t.target).has_value());
  t.heartbeat(TargetLifecycle::READY, true);
  CHECK(t.lifecycle() == TargetLifecycle::DRAINING);
  auto p = t.plan_created(t.make_op());
  if (p) CHECK(!t.c.reserve(*p).has_value());
}

// Data evidence the coordinator invalidated (its publisher was fenced) is not planned on.
NMC_TEST(invalidated_data_evidence_is_not_planned_on) {
  Ctx t;
  WorkerBootId publisher = WorkerBootId::make();
  CHECK(t.publish_data(publisher).has_value());
  CHECK(t.c.fence_worker(publisher).has_value());
  auto out = t.c.plan(t.make_op());
  CHECK(out.has_value() && !out.value().created);
}

// Epoch advance and restart supersede in-flight plans only; terminal outcomes stay as recorded.
NMC_TEST(epoch_advance_and_restart_keep_terminal_plans) {
  Ctx t(4);
  auto pf = t.plan_and_reserve(t.make_op());
  auto pu = t.plan_and_reserve(t.make_op());
  auto pc = t.plan_and_reserve(t.make_op());
  CHECK(pf.has_value() && pu.has_value() && pc.has_value());
  if (!pf || !pu || !pc) return;
  auto mf = t.dispatch(*pf);
  auto mu = t.dispatch(*pu);
  CHECK(mf.has_value() && mu.has_value());
  if (!mf || !mu) return;
  t.c.apply_result(result_for(*mf, false, false));
  t.c.apply_result(result_for(*mu, true, true));
  CHECK(t.c.cancel_plan(*pc).has_value());
  auto pr = t.plan_and_reserve(t.make_op());
  CHECK(pr.has_value());
  t.c.advance_epoch();
  CHECK(t.c.lifecycle_of(*pf) == ExecutionLifecycle::FAILED);
  CHECK(t.c.lifecycle_of(*pu) == ExecutionLifecycle::OUTCOME_UNKNOWN);
  CHECK(t.c.lifecycle_of(*pc) == ExecutionLifecycle::CANCELLED);
  if (pr) CHECK(t.c.lifecycle_of(*pr) == ExecutionLifecycle::SUPERSEDED);

  std::filesystem::remove(kTmp);
  CHECK(t.c.save(kTmp).has_value());
  Coordinator c2;
  CHECK(c2.load(kTmp).has_value());
  CHECK(c2.lifecycle_of(*pf) == ExecutionLifecycle::FAILED);
  CHECK(c2.lifecycle_of(*pu) == ExecutionLifecycle::OUTCOME_UNKNOWN);
  CHECK(c2.lifecycle_of(*pc) == ExecutionLifecycle::CANCELLED);
  std::filesystem::remove(kTmp);
}

// State beyond the persisted bounds (4096 entries per map, 64 per list) still yields a file
// that loads.
NMC_TEST(persisted_state_beyond_bounds_reloads) {
  Coordinator c;
  DatasetId ds = DatasetId::make();
  DataRegionId rg = DataRegionId::make();
  for (int i = 0; i < 4097; ++i) CHECK(c.create_operation(plain_op(ds, rg)).has_value());
  Program pg;
  pg.id = KernelOrProgramId::make(); pg.generation = ProgramGeneration(1); pg.name = "p";
  pg.data_types.assign(65, DataType::U8); pg.layouts = {Layout::CONTIGUOUS};
  CHECK(c.register_program(pg).has_value());
  std::filesystem::remove(kTmp);
  CHECK(c.save(kTmp).has_value());
  Coordinator c2;
  auto lr = c2.load(kTmp);
  CHECK(lr.has_value());
  if (lr) CHECK(c2.state().operations.size() <= 4096u);
  std::filesystem::remove(kTmp);
}

// Decoders reject counts above their bound and out-of-range enum values instead of reading
// the excess as the following fields or storing a value persistence cannot reload.
NMC_TEST(protocol_rejects_over_bound_counts_and_invalid_enums) {
  {
    RegisterTargetMsg m;
    m.target = NearMemoryTargetId::make(); m.generation = NearMemoryTargetGeneration(1);
    m.ops.assign(200, OperationClass::SUM); m.data_types = {DataType::U8}; m.layouts = {Layout::CONTIGUOUS};
    m.concurrency = 3; m.workspace = 77; m.owner_boot = WorkerBootId::make();
    ByteWriter w; encode_register_target(w, m);
    auto b = w.take();
    ByteReader r(b.data(), b.size());
    CHECK(!decode_register_target(r).has_value());
  }
  {
    CapabilityMsg m;
    m.target = NearMemoryTargetId::make(); m.generation = CapabilityGeneration(1);
    m.entries.assign(1025, CapabilityEntryWire{"operation:SUM", CapabilityState::SUPPORTED});
    m.evidence_generation = EvidenceGeneration(5); m.publisher = WorkerBootId::make();
    ByteWriter w; encode_capability(w, m);
    auto b = w.take();
    ByteReader r(b.data(), b.size());
    CHECK(!decode_capability(r).has_value());
  }
  {
    HeartbeatMsg m; m.target = NearMemoryTargetId::make(); m.lifecycle = static_cast<TargetLifecycle>(77);
    ByteWriter w; encode_heartbeat(w, m);
    auto b = w.take();
    ByteReader r(b.data(), b.size());
    CHECK(!decode_heartbeat(r).has_value());
  }
  {
    OperationSpec op = plain_op(DatasetId::make(), DataRegionId::make());
    op.retry_class = static_cast<RetryClass>(9);
    ByteWriter w; encode_client_register_op(w, ClientRegisterOperationMsg{op});
    auto b = w.take();
    ByteReader r(b.data(), b.size());
    auto dec = decode_client_register_op(r);
    CHECK(!dec.has_value());
    if (dec) {
      // What accepting it does: the stored value makes every later save unloadable.
      Coordinator c;
      c.create_operation(dec->op);
      std::filesystem::remove(kTmp);
      CHECK(c.save(kTmp).has_value());
      Coordinator c2;
      CHECK(c2.load(kTmp).has_value());
      std::filesystem::remove(kTmp);
    }
  }
}

// A target registration never rolls the target back to an older (or the same) generation.
NMC_TEST(stale_target_registration_rejected) {
  Ctx t;
  CHECK(t.register_target(NearMemoryTargetGeneration(2)).has_value());
  CHECK(!t.register_target(NearMemoryTargetGeneration(1)).has_value());
  CHECK(!t.register_target(NearMemoryTargetGeneration(2)).has_value());
  CHECK(t.c.target_generation(t.target) == NearMemoryTargetGeneration(2));
}

int main() { return tst::run_all(); }
