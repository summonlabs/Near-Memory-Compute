#include "nmc/coordinator.hpp"
#include "examples/support.hpp"
#include <cstdio>

int main() {
  using namespace nmc;
    nmc_example::Demo d;
  std::printf("drain: begin_drain -> %d\n", (int)d.c.begin_drain(d.target).has_value());
  auto op = d.make_sum_op(8ull << 30);
  auto out = d.c.plan(op);
  if (!out || !out.value().created) return 1;
  const bool admitted = d.c.reserve(out.value().plan.id).has_value();
  std::printf("drain: reserve during drain -> ok=%d\n", (int)admitted);
  return admitted ? 1 : 0;
}
