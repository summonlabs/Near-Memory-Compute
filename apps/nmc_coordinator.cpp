#include "nmc/coordinator.hpp"
#include "nmc/net.hpp"
#include "args.hpp"

#include <atomic>
#include <cstdio>
#include <exception>
#include <filesystem>
#include <future>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

using namespace nmc;

namespace {

// A connection. Frames are sent whole: a worker's connection is written to by its own thread
// and by every client that dispatches to it.
struct Conn {
  explicit Conn(TcpSocket s) : sock(std::move(s)) {}
  TcpSocket sock;
  std::mutex send_mu;
  std::thread thread;
  std::atomic<bool> done{false};

  bool send(FrameType type, ByteWriter& w, std::uint64_t corr) {
    const std::vector<std::uint8_t> payload = w.take();
    std::lock_guard<std::mutex> lk(send_mu);
    return send_frame(sock, type, std::span<const std::uint8_t>(payload.data(), payload.size()), corr).has_value();
  }
  void reply(const ClientReplyMsg& m, std::uint64_t corr) {
    ByteWriter w; encode_client_reply(w, m);
    send(FrameType::CLIENT_REPLY, w, corr);
  }
  void refuse(const Error& e) {
    std::fprintf(stderr, "refused: %s %s\n", e.code.c_str(), e.message.c_str());
    ByteWriter w; encode_error(w, ErrorMsg{e.code, e.message});
    send(FrameType::ERROR, w, 0);
  }
};

struct Pending {
  std::promise<ClientReplyMsg> promise;
  WorkerBootId boot;
};

struct Node {
  Coordinator coord;
  std::string persist;
  std::uint16_t port = 0;
  std::atomic<bool> running{true};
  std::mutex mu;  // guards the three containers
  std::map<WorkerBootId, Conn*> workers;
  std::map<DispatchId, Pending> pending;
  std::list<Conn> conns;

  // Everything a client is told rests on what is on disk by then.
  bool save(std::string& note) {
    if (persist.empty()) return true;
    auto r = coord.save(persist);
    if (r) return true;
    note = "not persisted: " + r.error().message;
    std::fprintf(stderr, "%s\n", note.c_str());
    return false;
  }

  void resolve_dispatch(DispatchId d, ClientReplyMsg reply) {
    std::promise<ClientReplyMsg> p;
    {
      std::lock_guard<std::mutex> lk(mu);
      auto it = pending.find(d);
      if (it == pending.end()) return;
      p = std::move(it->second.promise);
      pending.erase(it);
    }
    p.set_value(std::move(reply));
  }

  void worker_ended(WorkerBootId boot) {
    coord.on_worker_disconnected(boot);
    std::string note;
    save(note);
    std::map<DispatchId, std::promise<ClientReplyMsg>> to_set;
    {
      std::lock_guard<std::mutex> lk(mu);
      for (auto it = pending.begin(); it != pending.end();) {
        if (it->second.boot == boot) {
          to_set[it->first] = std::move(it->second.promise);
          it = pending.erase(it);
        } else { ++it; }
      }
      workers.erase(boot);
    }
    ClientReplyMsg reply;
    reply.ok = false;
    reply.ambiguous = true;
    reply.note = "worker disconnected; outcome unknown";
    for (auto& [d, p] : to_set) { (void)d; p.set_value(reply); }
    std::printf("WORKER-ENDED %llu\n", static_cast<unsigned long long>(boot.value()));
    std::fflush(stdout);
  }

  ClientReplyMsg dispatch(const ExecutionPlanId& plan_id) {
    ClientReplyMsg reply;
    reply.plan = plan_id;
    if (auto r = coord.reserve(plan_id); !r) { reply.note = "reserve failed: " + r.error().message; return reply; }
    const DispatchId d = DispatchId::make();
    auto dop = coord.prepare_dispatch(plan_id, d, AttemptId::make());
    if (!dop) {
      coord.cancel_plan(plan_id);  // return the admission of a plan left RESERVED
      reply.note = "dispatch refused: " + dop.error().message;
      return reply;
    }
    const DispatchMsg& dm = dop.value().message;
    std::future<ClientReplyMsg> answer;
    {
      // The worker stays registered while this holds the lock, so its end resolves the promise.
      std::unique_lock<std::mutex> lk(mu);
      auto it = workers.find(dm.worker_boot);
      Result<void> confirmed = it == workers.end() ? make_error("E_WORKER_UNKNOWN", "no worker connected")
                                                   : coord.confirm_dispatched(plan_id, d);
      if (!confirmed) {
        coord.cancel_plan(plan_id);
        reply.note = "dispatch refused: " + confirmed.error().message;
        return reply;
      }
      // Registered BEFORE sending so that a fast RESULT cannot be lost.
      Pending p; p.boot = dm.worker_boot;
      answer = p.promise.get_future();
      pending[d] = std::move(p);
    }
    // On disk before the worker can start: a restart then knows that this may have run.
    if (std::string note; !save(note)) {
      coord.cancel_plan(plan_id);
      ClientReplyMsg failed; failed.plan = plan_id; failed.note = note;
      resolve_dispatch(d, failed);
      return answer.get();
    }
    {
      std::lock_guard<std::mutex> lk(mu);
      auto it = workers.find(dm.worker_boot);
      if (it != workers.end()) {
        ByteWriter w; encode_dispatch(w, dm);
        // What arrived of a frame that failed is not known: the end of the connection makes
        // the outcome unknown and resolves the promise.
        if (!it->second->send(FrameType::DISPATCH, w, 0)) it->second->sock.shutdown();
      }
    }
    return answer.get();  // no timeout: resolved by the result or the end of the worker
  }

  // Applies a worker's completion and answers the client that waits for it.
  bool complete(const ResultMsg& m) {
    auto res = coord.apply_result(m);
    ClientReplyMsg reply;
    reply.plan = m.plan;
    if (res) {
      const ExecutionResult& r = res.value();
      reply.ok = true;
      reply.committed = r.committed;
      reply.ambiguous = r.ambiguous;
      reply.verification = r.verification;
      reply.output_bytes = r.output_bytes;
      reply.output_digest = r.output_digest;
      reply.note = r.note;
    } else {
      const auto state = coord.lifecycle_of(m.plan);
      // A completion that does not fit its running plan leaves nothing to wait for.
      if (state == ExecutionLifecycle::DISPATCHED) return false;
      reply.note = res.error().message;
    }
    if (std::string note; !save(note)) { reply.ok = false; reply.note = note; }
    resolve_dispatch(m.dispatch, std::move(reply));
    return true;
  }
};

ClientReplyMsg reply_for(const ExecutionResult& res) {
  ClientReplyMsg reply;
  reply.ok = true;
  reply.plan = res.plan;
  reply.committed = res.committed;
  reply.ambiguous = res.ambiguous;
  reply.verification = res.verification;
  reply.output_bytes = res.output_bytes;
  reply.output_digest = res.output_digest;
  reply.note = res.note;
  return reply;
}

// Worker frames count only on a connection that said HELLO, and what they publish belongs to
// that worker boot. Returns false when the connection has to end.
bool worker_frame(Node& node, Conn& c, const FrameReceive& fr, ByteReader& pr, WorkerBootId& boot) {
  const Error malformed = make_error("E_FRAME", std::string("malformed ") + to_string(fr.header.type));
  Result<void> done = malformed;
  if (fr.header.type == FrameType::HELLO) {
    auto m = decode_hello(pr);
    if (m) done = boot.is_null() ? node.coord.bind_worker_session(m->worker, m->worker_boot, m->name)
                                 : Result<void>(make_error("E_FRAME", "a connection is one worker"));
    if (done) {
      boot = m->worker_boot;
      std::lock_guard<std::mutex> lk(node.mu);
      node.workers[boot] = &c;
    }
  } else if (boot.is_null()) {
    done = make_error("E_FRAME", std::string(to_string(fr.header.type)) + " before HELLO");
    std::fprintf(stderr, "ignored: %s\n", done.error().message.c_str());
    return true;
  } else if (fr.header.type == FrameType::REGISTER_TARGET) {
    if (auto m = decode_register_target(pr)) { m->owner_boot = boot; done = node.coord.apply_register_target(*m); }
    std::string note;
    if (done && !node.save(note)) done = make_error("E_PERSIST_WRITE", note);
  } else if (fr.header.type == FrameType::CAPABILITY) {
    if (auto m = decode_capability(pr)) { m->publisher = boot; done = node.coord.apply_capability(*m); }
  } else if (fr.header.type == FrameType::DATA_EVIDENCE) {
    if (auto m = decode_data_evidence(pr)) { m->publisher = boot; done = node.coord.apply_data_evidence(*m); }
  } else if (fr.header.type == FrameType::HEARTBEAT) {
    if (auto m = decode_heartbeat(pr)) {
      m->publisher = boot;
      done = node.coord.apply_heartbeat(*m);
      // The end of a target outlasts a restart.
      std::string note;
      if (done && (m->lifecycle == TargetLifecycle::FAILED || m->lifecycle == TargetLifecycle::RETIRED) && !node.save(note))
        done = make_error("E_PERSIST_WRITE", note);
    }
  } else {  // RESULT
    auto m = decode_result(pr);
    if (m && m->worker_boot != boot) done = make_error("E_RESULT", "result in the name of another worker");
    else if (m && !node.complete(*m)) done = make_error("E_RESULT", "result does not fit the dispatched plan");
    else if (m) done = Result<void>();
    if (!done) { c.refuse(done.error()); return false; }
  }
  if (done) return true;
  c.refuse(done.error());
  return fr.header.type != FrameType::HELLO;
}

void client_frame(Node& node, Conn& c, const FrameReceive& fr, ByteReader& pr) {
  ClientReplyMsg reply;
  reply.note = std::string("malformed ") + to_string(fr.header.type);
  if (fr.header.type == FrameType::CLIENT_REGISTER_OPERATION) {
    if (auto m = decode_client_register_op(pr)) {
      auto r = node.coord.create_operation(m->op);
      reply.note = r ? "" : r.error().message;
      reply.ok = r && node.save(reply.note);
    }
  } else if (fr.header.type == FrameType::CLIENT_PLAN) {
    if (auto m = decode_client_plan(pr)) {
      auto out = node.coord.plan(m->op);
      if (out) {
        reply.ok = true;
        reply.created = out.value().created;
        reply.decision = out.value().decision;
        if (out.value().created) reply.plan = out.value().plan.id;
        reply.note = out.value().explanation.empty() ? "" : out.value().explanation.back();
      } else { reply.note = out.error().message; }
    }
  } else if (fr.header.type == FrameType::CLIENT_DISPATCH) {
    if (auto m = decode_client_dispatch(pr)) reply = node.dispatch(m->plan);
  } else {  // CLIENT_GET_RESULT
    if (auto m = decode_client_get_result(pr)) {
      if (node.coord.has_result(m->plan)) reply = reply_for(node.coord.result_of(m->plan));
      else reply.note = "no result";
    }
  }
  c.reply(reply, fr.header.correlation);
}

void serve(Node& node, Conn& c) {
  WorkerBootId boot;
  try {
    for (bool open = true; open && node.running;) {
      const FrameReceive fr = recv_frame(c.sock);
      if (fr.status != FrameReceive::Status::Ok) break;
      ByteReader pr(fr.payload.data(), fr.payload.size());
      switch (fr.header.type) {
        case FrameType::HELLO: case FrameType::REGISTER_TARGET: case FrameType::CAPABILITY:
        case FrameType::DATA_EVIDENCE: case FrameType::HEARTBEAT: case FrameType::RESULT:
          open = worker_frame(node, c, fr, pr, boot);
          break;
        case FrameType::CLIENT_REGISTER_OPERATION: case FrameType::CLIENT_PLAN:
        case FrameType::CLIENT_DISPATCH: case FrameType::CLIENT_GET_RESULT:
          client_frame(node, c, fr, pr);
          break;
        case FrameType::PING: {
          ByteWriter w;
          open = c.send(FrameType::PONG, w, fr.header.correlation);
          break;
        }
        case FrameType::SHUTDOWN: {
          node.running = false;
          auto wake = tcp_connect("127.0.0.1", node.port);  // the accept loop looks again
          break;
        }
        default:
          break;
      }
    }
  } catch (const std::exception& e) {
    std::fprintf(stderr, "connection ended: %s\n", e.what());
  }
  if (!boot.is_null()) node.worker_ended(boot);
  c.sock.shutdown();
  c.done = true;
}

int run(int argc, char** argv) {
  std::uint64_t port = 0, epoch = 1;
  std::string persist;
  if (!args::parse(argc, argv, {{"--port", &port, 0, 65535}, {"--epoch", &epoch, 1, 1'000'000}}, {{"--persist", &persist}})) {
    std::fprintf(stderr, "usage: nmc-coordinator [--port N] [--persist FILE] [--epoch N]\n");
    return 2;
  }
  auto init = net_init();
  if (!init) { std::fprintf(stderr, "net_init failed\n"); return 1; }

  Node node;
  node.persist = persist;
  node.coord.attach_coordinator(CoordinatorId::make());
  std::error_code ec;
  if (!persist.empty() && (std::filesystem::exists(persist, ec) || ec)) {
    auto lr = node.coord.load(persist);
    if (!lr) {
      // The file is left as it is: starting over would replace it.
      std::fprintf(stderr, "load failed: %s\n", lr.error().message.c_str());
      return 3;
    }
  }
  while (node.coord.current_epoch().value() < epoch) node.coord.advance_epoch();
  // The next coordinator has to follow this epoch, also when nothing else is saved.
  if (std::string note; !node.save(note)) return 1;

  TcpListener listener;
  auto lr = listener.listen("127.0.0.1", static_cast<std::uint16_t>(port));
  if (!lr) { std::fprintf(stderr, "listen failed: %s\n", lr.error().message.c_str()); return 2; }
  node.port = listener.bound_port();
  std::printf("PORT %u\n", node.port);
  std::fflush(stdout);

  while (node.running) {
    auto acc = listener.accept();
    if (!acc) { std::fprintf(stderr, "%s\n", acc.error().message.c_str()); break; }
    std::lock_guard<std::mutex> lk(node.mu);
    for (auto it = node.conns.begin(); it != node.conns.end();) {
      if (!it->done) { ++it; continue; }
      it->thread.join();
      it = node.conns.erase(it);
    }
    if (!node.running) break;
    Conn& c = node.conns.emplace_back(std::move(acc.value()));
    c.thread = std::thread([&node, &c] { serve(node, c); });
  }

  // Every connection ends before what it uses does.
  const bool ordered = !node.running;
  node.running = false;
  listener.close();
  {
    std::lock_guard<std::mutex> lk(node.mu);
    for (Conn& c : node.conns) c.sock.shutdown();
  }
  for (Conn& c : node.conns) c.thread.join();
  node.conns.clear();
  net_cleanup();
  return ordered ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
  try {
    return run(argc, argv);
  } catch (const std::exception& e) {
    std::fprintf(stderr, "nmc-coordinator: %s\n", e.what());
    return 1;
  }
}
