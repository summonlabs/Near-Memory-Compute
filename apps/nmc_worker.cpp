#include "nmc/backend.hpp"
#include "nmc/net.hpp"
#include "args.hpp"

#include <cstdio>
#include <exception>
#include <string>
#include <vector>

using namespace nmc;

namespace {
bool send_msg(TcpSocket& sock, FrameType type, ByteWriter& w, std::uint64_t corr) {
  std::vector<std::uint8_t> payload = w.take();
  return send_frame(sock, type, std::span<const std::uint8_t>(payload.data(), payload.size()), corr).has_value();
}

int run(int argc, char** argv) {
  std::string host = "127.0.0.1", coord, name = "worker", target_name = "nm-target";
  bool synthetic = false, hold_result = false;
  std::uint64_t port = 0, latency = 12'000'000, throughput = 100ull << 30, concurrency = 4;
  std::uint64_t dataset_id = 1000, region_id = 1001, domain_id = 2000;
  const auto colon = [&] { return coord.rfind(':'); };
  bool usable = args::parse(argc, argv,
      {{"--latency", &latency, 1, UINT64_MAX}, {"--throughput", &throughput, 0, UINT64_MAX},
       {"--dataset-id", &dataset_id, 1, UINT64_MAX}, {"--region-id", &region_id, 1, UINT64_MAX},
       {"--domain-id", &domain_id, 1, UINT64_MAX}, {"--concurrency", &concurrency, 1, UINT32_MAX}},
      {{"--coordinator", &coord}, {"--name", &name}, {"--target", &target_name}},
      {{"--synthetic", &synthetic}, {"--hold-result", &hold_result}});
  if (usable && colon() != std::string::npos) {
    host = coord.substr(0, colon());
    const std::string digits = coord.substr(colon() + 1);
    const auto [end, ec] = std::from_chars(digits.data(), digits.data() + digits.size(), port);
    usable = ec == std::errc{} && end == digits.data() + digits.size() && port >= 1 && port <= 65535;
  } else {
    usable = false;
  }
  if (!usable) {
    std::fprintf(stderr, "usage: nmc-worker --coordinator ADDRESS:PORT [--name TEXT] [--target TEXT] [--synthetic]\n"
                         "       [--hold-result] [--latency NS] [--throughput BPS] [--concurrency N]\n"
                         "       [--dataset-id N] [--region-id N] [--domain-id N]\n");
    return 2;
  }

  WorkerId wid = WorkerId::make();
  WorkerBootId boot = WorkerBootId::make();
  NearMemoryTargetId target = NearMemoryTargetId::make();

  std::printf("WORKER %s boot=%llu target=%llu region=%llu\n", name.c_str(),
              (unsigned long long)boot.value(), (unsigned long long)target.value(), (unsigned long long)region_id);
  std::fflush(stdout);

  auto conn = tcp_connect(host, static_cast<std::uint16_t>(port));
  if (!conn) { std::fprintf(stderr, "connect failed\n"); return 1; }
  TcpSocket sock = std::move(conn.value());
  std::uint64_t corr = 1;

  {
    HelloMsg m; m.worker = wid; m.worker_boot = boot; m.name = name;
    ByteWriter w; encode_hello(w, m);
    if (!send_msg(sock, FrameType::HELLO, w, corr++)) { std::fprintf(stderr, "hello send failed\n"); return 1; }
  }
  // What the engine of this worker executes, and nothing else.
  std::vector<OperationClass> ops = {OperationClass::SUM, OperationClass::MIN, OperationClass::COUNT,
                                     OperationClass::MAX, OperationClass::FILTER};
  if (synthetic) ops.insert(ops.end(), {OperationClass::CHECKSUM, OperationClass::HASH});
  {
    RegisterTargetMsg m;
    m.target = target;
    m.generation = NearMemoryTargetGeneration(1);
    m.provider = synthetic ? ProviderKind::SYNTHETIC : ProviderKind::REAL;
    m.kind = synthetic ? TargetKind::SYNTHETIC : TargetKind::HOST_CPU_LOCAL;
    m.synthetic = synthetic;
    m.name = target_name;
    m.ops = ops;
    m.data_types = {DataType::U8};
    m.layouts = {Layout::CONTIGUOUS};
    m.max_input_bytes = 8ull << 30;
    m.alignment = 1;
    m.concurrency = static_cast<std::uint32_t>(concurrency);
    m.workspace = 1ull << 20;
    m.owner_boot = boot;
    ByteWriter w; encode_register_target(w, m);
    if (!send_msg(sock, FrameType::REGISTER_TARGET, w, corr++)) { std::fprintf(stderr, "register failed\n"); return 1; }
  }
  {
    CapabilityMsg m;
    m.target = target;
    m.publisher = boot;
    m.generation = CapabilityGeneration(1);
    m.evidence_generation = EvidenceGeneration(1);
    for (auto o : ops) m.entries.push_back({std::string("operation:") + to_string(o), CapabilityState::SUPPORTED});
    ByteWriter w; encode_capability(w, m);
    if (!send_msg(sock, FrameType::CAPABILITY, w, corr++)) return 1;
  }
  {
    DataEvidenceMsg m;
    m.region = DataRegionId(region_id);
    m.region_generation = DataRegionGeneration(1);
    m.dataset = DatasetId(dataset_id);
    m.dataset_generation = DatasetGeneration(1);
    m.memory_domain = MemoryDomainId(domain_id);
    m.memory_domain_generation = MemoryDomainGeneration(1);
    m.present = true; m.current = true; m.reachable = true;
    m.publisher = boot;
    ByteWriter w; encode_data_evidence(w, m);
    if (!send_msg(sock, FrameType::DATA_EVIDENCE, w, corr++)) return 1;
  }
  {
    HeartbeatMsg m;
    m.target = target;
    m.lifecycle = TargetLifecycle::READY;
    m.reachable = true;
    m.queue_depth = 0;
    m.latency_ns = latency;
    m.throughput_bps = throughput;
    m.confidence = 0.95;
    ByteWriter w; encode_heartbeat(w, m);
    if (!send_msg(sock, FrameType::HEARTBEAT, w, corr++)) return 1;
  }

  // The answer to a PING comes after everything above was dealt with.
  { ByteWriter w; if (!send_msg(sock, FrameType::PING, w, corr++)) return 1; }

  while (true) {
    FrameReceive fr = recv_frame(sock);
    if (fr.status == FrameReceive::Status::Disconnect) break;
    if (fr.status != FrameReceive::Status::Ok) break;
    ByteReader pr(fr.payload.data(), fr.payload.size());
    switch (fr.header.type) {
      case FrameType::PING: { ByteWriter w; if (!send_msg(sock, FrameType::PONG, w, fr.header.correlation)) return 1; break; }
      case FrameType::PONG:
        std::printf("READY %s\n", name.c_str());
        std::fflush(stdout);
        break;
      case FrameType::ERROR: {
        auto e = decode_error(pr);
        std::fprintf(stderr, "refused: %s\n", e ? (e->code + " " + e->message).c_str() : "malformed answer");
        return 3;
      }
      case FrameType::DISPATCH: {
        auto dm = decode_dispatch(pr);
        // A dispatch that is not for this very incarnation and target is not executed.
        if (!dm || dm->worker_boot != boot || dm->target != target) {
          std::fprintf(stderr, "dispatch refused\n");
          return 3;
        }
        BackendRequest req;
        req.op_class = dm->op_class;
        req.data_type = dm->data_type;
        req.input = std::span<const std::uint8_t>(dm->payload.data(), dm->payload.size());
        req.input_bytes = req.input.size();
        BackendResult r = synthetic ? synthetic_execute(req) : host_local_execute(req);
        if (hold_result) {
          std::printf("WORKER %s executed but withheld result (dispatch=%llu)\n", name.c_str(),
                      (unsigned long long)dm->dispatch.value());
          std::fflush(stdout);
          break;
        }
        ResultMsg rm;
        rm.plan = dm->plan; rm.plan_gen = dm->plan_gen;
        rm.dispatch = dm->dispatch; rm.attempt = dm->attempt;
        rm.target = dm->target; rm.target_gen = dm->target_gen;
        rm.worker_boot = dm->worker_boot; rm.epoch = dm->epoch;
        rm.dataset_gen = dm->dataset_gen; rm.region_gen = dm->region_gen;
        rm.operation_gen = dm->operation_gen;
        rm.result_gen = ResultGeneration(1);
        rm.output = r.output;
        rm.output_digest = to_hex(r.digest);
        rm.unknown = !r.ok;
        rm.note = r.note;
        ByteWriter w; encode_result(w, rm);
        if (!send_msg(sock, FrameType::RESULT, w, corr++)) return 1;
        break;
      }
      case FrameType::SHUTDOWN:
        return 0;
      default:
        break;
    }
  }
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    return run(argc, argv);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "nmc-worker: %s\n", e.what());
    return 1;
  }
}
