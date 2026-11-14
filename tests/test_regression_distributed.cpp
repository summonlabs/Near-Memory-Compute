// Multiprocess regression tests for worker-frame authority at the coordinator: worker frames
// count only on a connection that said HELLO, and evidence belongs to the sending worker.
#include "nmc/net.hpp"
#include "test_framework.hpp"

// Windows headers after the nmc headers (their macros collide with nmc enumerators).
#define NOMINMAX
#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#include "proc.hpp"

#include <filesystem>

using namespace nmc;

namespace {

constexpr std::uint64_t kGiB = 1024ull * 1024 * 1024;

std::filesystem::path g_build_root;
std::string g_config;
std::filesystem::path exe_path(const char* name) { return g_build_root / g_config / name; }

uint16_t start_coordinator(proc::Child& coordinator) {
  auto sp = proc::spawn(exe_path("nmc-coordinator.exe").string(), {"--port", "0"}, true);
  if (!sp) { std::printf("  spawn coordinator failed: %s\n", sp.error().message.c_str()); return 0; }
  coordinator = std::move(sp.value());
  std::string line;
  if (!coordinator.read_line(line)) return 0;
  std::size_t p = line.find(' ');
  if (p == std::string::npos) return 0;
  return static_cast<uint16_t>(std::stoi(line.substr(p + 1)));
}

bool send_msg(TcpSocket& s, FrameType type, ByteWriter& w, uint64_t& corr) {
  auto p = w.take();
  return send_frame(s, type, std::span<const std::uint8_t>(p.data(), p.size()), corr++).has_value();
}

std::optional<ClientReplyMsg> request(TcpSocket& s, FrameType type, ByteWriter& w, uint64_t& corr) {
  if (!send_msg(s, type, w, corr)) return std::nullopt;
  FrameReceive fr = recv_frame(s);
  if (fr.status != FrameReceive::Status::Ok) return std::nullopt;
  ByteReader pr(fr.payload.data(), fr.payload.size());
  return decode_client_reply(pr);
}

void send_hello(TcpSocket& s, WorkerBootId boot, uint64_t& corr) {
  HelloMsg m; m.worker = WorkerId::make(); m.worker_boot = boot; m.name = "test-worker";
  ByteWriter w; encode_hello(w, m); send_msg(s, FrameType::HELLO, w, corr);
}

// A ready synthetic target with SUM support (fire-and-forget worker frames).
void publish_target(TcpSocket& s, NearMemoryTargetId target, WorkerBootId owner, uint64_t& corr) {
  RegisterTargetMsg rt;
  rt.target = target; rt.generation = NearMemoryTargetGeneration(1);
  rt.provider = ProviderKind::SYNTHETIC; rt.kind = TargetKind::SYNTHETIC; rt.synthetic = true;
  rt.name = "t"; rt.ops = {OperationClass::SUM}; rt.data_types = {DataType::U8};
  rt.layouts = {Layout::CONTIGUOUS}; rt.max_input_bytes = 16 * kGiB; rt.alignment = 1;
  rt.concurrency = 4; rt.workspace = 1 << 20; rt.owner_boot = owner;
  { ByteWriter w; encode_register_target(w, rt); send_msg(s, FrameType::REGISTER_TARGET, w, corr); }
  CapabilityMsg cap;
  cap.target = target; cap.generation = CapabilityGeneration(1); cap.evidence_generation = EvidenceGeneration(1);
  cap.entries = {{"operation:SUM", CapabilityState::SUPPORTED}}; cap.publisher = owner;
  { ByteWriter w; encode_capability(w, cap); send_msg(s, FrameType::CAPABILITY, w, corr); }
  HeartbeatMsg hb;
  hb.target = target; hb.lifecycle = TargetLifecycle::READY; hb.reachable = true;
  hb.latency_ns = 12'000'000; hb.throughput_bps = 100 * kGiB; hb.confidence = 0.95;
  { ByteWriter w; encode_heartbeat(w, hb); send_msg(s, FrameType::HEARTBEAT, w, corr); }
}

void publish_data(TcpSocket& s, uint64_t dataset, uint64_t region, WorkerBootId publisher, uint64_t& corr) {
  DataEvidenceMsg ev;
  ev.region = DataRegionId(region); ev.region_generation = DataRegionGeneration(1);
  ev.dataset = DatasetId(dataset); ev.dataset_generation = DatasetGeneration(1);
  ev.memory_domain = MemoryDomainId(77); ev.memory_domain_generation = MemoryDomainGeneration(1);
  ev.present = true; ev.current = true; ev.reachable = true; ev.publisher = publisher;
  ByteWriter w; encode_data_evidence(w, ev); send_msg(s, FrameType::DATA_EVIDENCE, w, corr);
}

// Registers an 8 GiB SUM over the region and asks for a plan; returns whether one was created.
std::optional<bool> plan_created(TcpSocket& s, uint64_t dataset, uint64_t region, uint64_t& corr) {
  OperationSpec op;
  op.id = OperationId::make(); op.generation = OperationGeneration(1); op.op_class = OperationClass::SUM;
  op.dataset = DatasetId(dataset); op.dataset_generation = DatasetGeneration(1);
  op.region = DataRegionId(region); op.region_generation = DataRegionGeneration(1);
  op.shape = DataShape{8 * kGiB, DataType::U8, Layout::CONTIGUOUS, 1};
  op.input_bytes = 8 * kGiB; op.output_bytes = 8; op.output_data_type = DataType::U64;
  op.retry_class = RetryClass::REPLAY_SAFE; op.integrity = IntegrityRequirement::CHECKED;
  op.policy = PolicyId(1); op.policy_generation = PolicyGeneration(1);
  ByteWriter w1; encode_client_register_op(w1, ClientRegisterOperationMsg{op});
  auto r1 = request(s, FrameType::CLIENT_REGISTER_OPERATION, w1, corr);
  if (!r1 || !r1->ok) return std::nullopt;
  ByteWriter w2; encode_client_plan(w2, ClientPlanMsg{op.id});
  auto r2 = request(s, FrameType::CLIENT_PLAN, w2, corr);
  if (!r2 || !r2->ok) return std::nullopt;
  return r2->created;
}

}  // namespace

// Worker frames on a connection that never said HELLO are not authority: they would create a
// target no worker session owns and evidence no disconnect could ever invalidate.
NMC_TEST(worker_frames_require_hello) {
  proc::Child coordinator;
  uint16_t port = start_coordinator(coordinator);
  CHECK(port != 0);
  if (port == 0) return;
  auto conn = tcp_connect("127.0.0.1", port);
  CHECK(conn.has_value());
  if (conn) {
    TcpSocket s = std::move(conn.value());
    uint64_t corr = 1;
    publish_target(s, NearMemoryTargetId::make(), WorkerBootId::make(), corr);
    publish_data(s, 5000, 5001, WorkerBootId::make(), corr);
    // Frames on one connection are handled in order: the plan sees everything sent above.
    auto created = plan_created(s, 5000, 5001, corr);
    CHECK(created.has_value());
    CHECK(created.has_value() && !created.value());
  }
  coordinator.stop(1);
}

// Evidence is attributed to the worker that sent it, whatever publisher the message names, so
// that worker's disconnect invalidates it.
NMC_TEST(evidence_publisher_is_the_sending_worker) {
  proc::Child coordinator;
  uint16_t port = start_coordinator(coordinator);
  CHECK(port != 0);
  if (port == 0) return;
  uint64_t corr = 1;
  {
    auto c1 = tcp_connect("127.0.0.1", port);
    CHECK(c1.has_value());
    if (!c1) { coordinator.stop(1); return; }
    TcpSocket w1 = std::move(c1.value());
    send_hello(w1, WorkerBootId::make(), corr);
    publish_data(w1, 6000, 6001, WorkerBootId::make() /* names another publisher */, corr);
    // Half-close and read to EOF: the coordinator closes this connection only after it has
    // processed the worker's disconnect.
    ::shutdown(static_cast<SOCKET>(w1.native_handle()), SD_SEND);
    while (recv_frame(w1).status == FrameReceive::Status::Ok) {}
  }
  auto c2 = tcp_connect("127.0.0.1", port);
  CHECK(c2.has_value());
  if (c2) {
    TcpSocket w2 = std::move(c2.value());
    WorkerBootId b2 = WorkerBootId::make();
    send_hello(w2, b2, corr);
    publish_target(w2, NearMemoryTargetId::make(), b2, corr);
    // The region's only evidence came from the worker that disconnected.
    auto created = plan_created(w2, 6000, 6001, corr);
    CHECK(created.has_value());
    CHECK(created.has_value() && !created.value());
  }
  coordinator.stop(1);
}

int main(int argc, char** argv) {
  (void)argc;
  // The test exe lives at <build>/tests/<Config>; the coordinator at <build>/<Config>.
  std::filesystem::path here = std::filesystem::path(argv[0]).parent_path();
  g_config = here.filename().string();
  g_build_root = here / ".." / "..";
  return tst::run_all();
}
