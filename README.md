# SkyReroute

**A disruption-first airline booking and rebooking service.** CS6650 Building Scalable Distributed Systems, final project, by Ankit Baral and Soham Santra.

When an airline cancels hundreds of flights at once (Southwest, December 2022; Delta after the CrowdStrike outage, July 2024), its booking systems fail exactly when they are needed most. Stranded passengers all retry in the same few minutes, and three things go wrong:

- **Overselling.** Replicas disagree on who owns a seat, so the same seat is sold twice.
- **Collapse.** Queues and retries push the core past capacity, so throughput *falls* as load rises.
- **Unfairness.** Whoever refreshes fastest gets the scarce seats, not whoever needs them most.

We built SkyReroute to treat that disruption as the main design case, and we measured each failure mode on AWS across three availability zones.

## Graded components

| Component | Where |
|---|---|
| **Code** | This repository. Go, standard library only: `cmd/`, `internal/`. Experiment harness: `internal/bench`. Analysis: `analysis/`. AWS: `deploy/`. History: [commits](https://github.com/anbaral/cs6650-final/commits/main), [pull requests](https://github.com/anbaral/cs6650-final/pulls?q=is%3Apr) and [issues](https://github.com/anbaral/cs6650-final/issues?q=is%3Aissue) |
| **Project management** | [`report/final/SkyReroute_Project_Management.pdf`](report/final/SkyReroute_Project_Management.pdf): how we broke the problem down, plan vs. actual, who did what, design changes, problems we hit |
| **Experiments report** (≤5 pages) | [`report/final/SkyReroute_Experiments_Report.pdf`](report/final/SkyReroute_Experiments_Report.pdf): E1–E7, each with purpose, tradeoff, results, analysis and limitations |
| **Presentation slides** | [`report/final/SkyReroute_Slides.pdf`](report/final/SkyReroute_Slides.pdf) |
| Supporting write-ups | [`report/final/inventory_and_resilience.md`](report/final/inventory_and_resilience.md): the fencing design note and long-form E3/E4/E4b/E7. HW9 proposal: [`report/SkyReroute_HW9_Project_Liftoff.pdf`](report/SkyReroute_HW9_Project_Liftoff.pdf) |

## What we built

```
 clients ──► gateway ──► shard 0: leader + 2 followers   (majority-acknowledged replicated log)
            │ routing     shard 1: leader + 2 followers
            │ waiting room ...
            │ failure detector ── fence a majority at epoch+1 ──► promote the most up-to-date follower
            └─ /metrics /events /topology ──► Disruption Copilot (read-only) ──► "what is wrong, what to do"
 cancellation stream ──► priority rebooking engine ──► notifications
```

- **Inventory core** (`internal/shard`). Seats are sharded by flight. Each shard has three replicas: one leader takes writes and acknowledges a write once a majority stores it.
  - Seat holds carry a TTL. Expired holds are released in batches.
  - An idempotency cache makes client retries safe.
  - Epochs act like Raft terms. A replica truncates any log tail that diverges from the leader's, and a leader steps down when it loses contact with a majority (check-quorum).
  - A `naive` mode gives the Dynamo-style baseline for E3.
- **Gateway** (`internal/gateway`).
  - Routes each request to its shard.
  - Runs a priority waiting room that caps in-flight work per shard.
  - Propagates deadlines (`X-Request-Timeout-Ms`) and stamps trace IDs.
  - Runs a heartbeat failure detector with **fence-then-promote** failover. It promotes a follower only with a fenced majority, so an old leader can never commit again.
- **Client** (`internal/client`). Idempotency keys, plus capped exponential backoff with full jitter.
- **Disruption path.** An event stream with consumer groups (`internal/eventlog`, a Kafka stand-in) and a priority rebooking engine (`internal/rebook`).
- **Disruption Copilot** (`internal/copilot`).
  - A separate read-only process. It turns the last 30 s of metrics and failover events into a ~3.6 KB digest.
  - It asks an LLM (Bedrock, Anthropic, or any OpenAI-compatible server) for conditions, affected shards and actions, chosen from fixed lists.
  - If the model times out, returns an invalid answer, or the budget runs out, deterministic rules answer instead. It is never on the booking path.
- **Observability.** Every process exposes Prometheus metrics. The Prometheus + Grafana stack and dashboard are in `deploy/observability`.
- **Bench** (`internal/bench`).
  - Starts real multi-process clusters, locally or across EC2 hosts through `skyreroute agent`.
  - Generates open-loop or closed-loop load.
  - Injects faults (SIGKILL, SIGSTOP/SIGCONT, restart).
  - Audits every acknowledged booking afterwards.

## Results at a glance (AWS, 8 × c5.large, us-west-2, replicas in 3 AZs)

| | Result | Target |
|---|---|---|
| E1 scaling | 87 → 661 bookings/s from 1 to 8 shards (95% of linear); a hot spot stays at one shard's capacity | ≥80% ✓ |
| E2 surge | Waiting room: healthy 4 s after a 3× surge, 0 timeouts. Without it: ~58k timeouts, 18 s to recover | ✓ |
| E3 contention | 0 seats sold twice in 10 trials. The any-replica baseline sold 129–158 seats twice per trial | 0 ✓ |
| E4 failover | Leader replaced in 252–276 ms; client gap under 0.35 s; 0 of ~50k bookings lost | <1 s ✓ |
| E4b stale leader | 0 of ~64k writes sent to a deposed leader acknowledged; promotion refused when 2 of 3 replicas are down | 0 ✓ |
| E5 fairness | P0 passengers 100% rebooked same-day, vs. ~38% first-come-first-served | ≥95% ✓ |
| E6 Copilot | 33 labelled incidents: rules 100% exact; a local 3B LLM 30% (finds every failover, misses overload and hot spots), p50 12.7 s; a hung model falls back within the timeout; polling 10×/s left booking p99 unchanged | never block bookings ✓ |
| E7 worst case | Hot spot + surge + frozen leader at once: still 0 lost and 0 double-sold. P0 surge success stays ~48%, because one leader owns each hot flight | P0 ≥95% ✗ |

Every replicated write includes a **simulated 5 ms durable-write delay**, so absolute capacity reflects that delay, not the hardware.

## Running it

```sh
go build -o bin/skyreroute ./cmd/skyreroute
go test -race ./...
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt

./bin/skyreroute bench all -results results            # E1–E5, E4b, E7 locally (~15 min, ports 7100–7300)
./bin/skyreroute bench scaling|surge|contention|failover|rejoin|fairness|worstcase [-quick]
.venv/bin/python analysis/plots.py results figures      # figures + results/summary.json
.venv/bin/python analysis/worstcase.py results/aws-final figures/aws-final
```

`surge`, `failover`, `rejoin`, `worstcase` and `incidents` read capacity from `<results>/scaling.json`, so run `scaling` first.

**Copilot (E6)**

```sh
./bin/skyreroute bench incidents -results results/copilot          # stage 33 labelled incidents (~20 min)
./bin/skyreroute bench copilot-overhead -results results/copilot   # booking latency with and without the copilot
./bin/skyreroute copilot eval -backend rules  -out results/copilot/eval_rules.json
./bin/skyreroute copilot eval -backend broken -timeout 2s -out results/copilot/eval_broken.json   # model outage
# any OpenAI-compatible model server, e.g. a local one:
#   pip install mlx-lm && mlx_lm.server --model mlx-community/Qwen2.5-3B-Instruct-4bit --port 8080
./bin/skyreroute copilot eval -backend openai -base-url http://127.0.0.1:8080 -model mlx-community/Qwen2.5-3B-Instruct-4bit -timeout 60s -max-tokens 500 -in-price 0 -out-price 0 -out results/copilot/eval_llm.json
# or: -backend bedrock -model <bedrock model or inference-profile id>   |   -backend anthropic -model <model> (ANTHROPIC_API_KEY)
./bin/skyreroute copilot watch -gateway http://127.0.0.1:7100      # live, one JSON report every 5 s
```

**Demo with dashboards**

```sh
./bin/skyreroute bench demo                                   # 4-shard cluster + surge at 30 s, leader crash at 70 s, frozen leader at 100 s
docker compose -f deploy/observability/docker-compose.yml up -d   # Grafana on http://localhost:3000 (dashboard "SkyReroute")
./bin/skyreroute copilot watch
```

**AWS**

`deploy/aws-bench.sh up | run [exp] | status | fetch | down` uses whatever AWS credentials are in the environment. It brings up 6 shard hosts (two per AZ across `us-west-2a/b/c`), a gateway host and a load-generator host, all `c5.large`. The load generator runs `skyreroute bench ... -shard-hosts ... -gateway-host ...` and controls processes on the other hosts through `skyreroute agent`. `OUT=<dir>` keeps a run apart from the others. Every instance terminates itself after 3 hours, and `down` deletes everything by tag. A full suite takes about 13 minutes and costs about $0.30.

## Repository map

| Path | What |
|---|---|
| `internal/shard` | Replica: seat state machine, replicated log, fencing, rejoin, reaper, idempotency. `go test -race ./internal/shard` |
| `internal/gateway` | Routing, waiting room, failure detector and fence-then-promote, `/metrics`, `/events`, `/topology` |
| `internal/copilot` | Metrics digest, rule fallback, Bedrock (SigV4, stdlib), Anthropic and OpenAI-compatible clients, evaluation |
| `internal/bench` | Cluster launcher (local and multi-host), experiments E1–E7, incident staging, demo |
| `deploy/` | `aws-bench.sh`; `observability/` (Prometheus, Grafana, dashboard) |
| `results/` | Raw JSON for every run. HW9 baseline at top level; `after-fixes/` local re-runs; `aws/` and `aws-final/` two independent AWS runs; `copilot/` E6 (and `copilot-dev/`, the tuning set) |
| `figures/` | Plots generated from `results/` |
| `report/` | HW9 proposal and its build script; `final/` the final PDFs and their build scripts (every number is read from `results/`) |

## Project history

- **Nov 4–15.** Proposal. The team went from three people to two, and we re-scoped.
- **Nov 16–22.** Local prototype and E1–E5. HW9 report.
- **Nov 23 – Dec 1.**
  - Soham added fencing and safe rejoin of deposed leaders (PR #2).
  - He also fixed the E2 hold-expiry relapse and added deadline propagation (PR #3).
- **Dec 12.**
  - Ankit reviewed and fixed #2 and #3 and merged them.
  - Ankit built the multi-host bench and ran the first AWS run.
  - Soham ran E7 and a second AWS run, and wrote the inventory sections (PR #4).
- **Dec 12–13.** Ankit built the Disruption Copilot and E6, the observability stack, and the final reports and slides.

Details are in the project-management PDF.
