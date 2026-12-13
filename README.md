# SkyReroute — local prototype

Disruption-first airline booking service (CS6650 final project). Go standard library only.

```
go build -o bin/skyreroute ./cmd/skyreroute
./bin/skyreroute bench all -results results     # ~10 min; starts real multi-process clusters on 127.0.0.1:7100-7300
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python analysis/plots.py results       # -> figures/*.png, results/summary.json
.venv/bin/python report/build_report.py          # -> report/SkyReroute_HW9_Project_Liftoff.pdf
```

Single experiments: `bench scaling|surge|contention|failover|rejoin|fairness|worstcase [-quick]`.
(`surge`, `failover`, `rejoin` and `worstcase` read capacity from `<results>/scaling.json`, so run `scaling` first.)
The combined worst case has its own plot script: `.venv/bin/python analysis/worstcase.py results/after-fixes figures` → `figures/e7_worstcase.png`.

| Path | What |
|---|---|
| internal/shard | replica: seat state machine, replicated log (Raft-style prev-index/epoch check, divergent-tail truncation on rejoin), epoch fencing, hold TTL reaper, idempotency; `naive` mode = Dynamo-style baseline. `go test -race ./internal/shard` |
| internal/gateway | routing, priority waiting room, heartbeat failover + promotion (needs a reachable majority; picks the most up-to-date log), trace IDs, /metrics, /events, /topology |
| internal/client | booking client: idempotency keys, capped exponential backoff with full jitter |
| internal/eventlog | in-memory event stream with consumer-group offsets (Kafka stand-in) |
| internal/rebook | FCFS vs priority rebooking engine |
| internal/bench | cluster launcher (kill / pause / resume / restart) + experiments E1–E5, E4b `rejoin` (stale-leader fencing, restart catch-up, two-replica loss) and E7 `worstcase` (hot spot + surge + frozen leader + abandoned holds at once) with invariant audits |

Local numbers use a simulated 5 ms durable-write delay per replica; absolute values are illustrative.

Final-report write-ups for the inventory core (why fence-then-promote instead of etcd, E3, E4, E4b, E7): [`report/final/inventory_and_resilience.md`](report/final/inventory_and_resilience.md).

## Hardening after HW9 (Dec 1)

`results/after-fixes/` holds re-runs on the current code. The top-level `results/*.json` stay as the HW9 baseline the report cites. The two large raw files (`surge.json.gz`, `failover.json.gz`) are gzipped; read them with `gunzip -k`.

| Change | Where | Why |
|---|---|---|
| Expired holds are released in batches (≤128 seats per log entry, ≤4 entries per 200 ms tick, lock released between them) | `shard.reaper` | E2's second collapse: thousands of orphaned holds expiring together took one replicated write each and starved new bookings |
| Deadline propagation: the client sends `X-Request-Timeout-Ms`; the gateway and shard turn it into a local deadline and skip work for callers that have already left | `client`, `gateway.proxy`, `shard` | Less core work for nobody (E2 wasted work) |
| A leader no longer abdicates over slow acks. A write that misses the 750 ms commit timeout is kept, applied and answered `503 commit_pending`; the client's retry (same idempotency key) is answered only once the entry has committed | `shard.commit`, `shard.replay` | Under overload, all 4 leaders stepped down permanently (old code too) and the shard never came back |
| Check-quorum: stop taking writes after `CheckQuorum` (3 s) with no majority contact; resume automatically if the majority returns and no newer epoch exists | `shard.maybeResume` | Lets the coordinator fail over during a real partition without killing shards that are just slow |
| Failover = fence a majority at the new epoch (`POST /fence`, like a Raft vote), then promote the most up-to-date fenced replica | `gateway.failover` | Closes a window where a slow, not dead, old leader could commit with one follower and have that acknowledged write overwritten by the new leader |
| Idempotent replays require the original entry to be committed (current-epoch majority); a promoted leader commits a no-op first | `shard.committed` | A retry could be answered "done" for an entry stored on only one replica |
| `POST /release` (by hold ID or the hold's idempotency key) and `client.ReleaseOnGiveUp`, **off by default** | `shard`, `client` | Measured: without admission control it made things worse (6,699 vs 8,871 booked), and with the waiting room it made no difference |

E2 surge, baseline → after:

| | No admission: baseline | No admission: after | Waiting room: baseline | Waiting room: after |
|---|---|---|---|---|
| Healthy again after the surge | 12 s, then **relapsed at 44 s**, never recovered | **12 s, stayed healthy** | 4 s | 4 s (one 1-second p99 blip at 36 s, all booked) |
| Booked after the surge | 5,327 / 5,706 | 5,132 / 5,132 (see note) | 5,709 / 5,715 | 5,690 / 5,693 |
| Core work wasted on clients who had left | 22,910 | 4,686 | 0 | 0 |
| Client timeouts | 59,857 | 37,139 | 0 | 0 |

Note on wasted work: the HW9 baseline counted every request the core finished after its client had left, whatever the status. The new gateway counts only successful (200) ones, plus those past the propagated deadline, so part of the drop from 22,910 to 4,686 comes from the narrower definition. Re-run the baseline with the new metric before quoting this number.

Note: in the no-admission runs on this laptop the load generator itself ran out of ephemeral ports ("can't assign requested address"). It generated about 17k arrivals instead of 22k, so compare the shape (recovery and relapse), not the absolute counts.

Regression runs after the changes (`results/after-fixes/`): contention (safe) 0 seats sold twice in 5 of 5 trials, with every abandoned hold resold; failover promotes in 253–256 ms with 0 lost; rejoin shows 0 of about 17k stale-leader writes acknowledged and a refused promotion when two replicas are down. Tests: `go test -race ./internal/shard` (10 tests).

## Running on AWS

`deploy/aws-bench.sh up | run | status | fetch | down` runs the same experiments on EC2 with whatever AWS credentials are in the environment: 6 shard hosts (two per AZ across `us-west-2a/b/c`, so each shard's three replicas are in three different AZs), one gateway host and one load-generator host, all `c5.large`. The load generator runs `skyreroute bench ... -shard-hosts ... -gateway-host ...`, which starts, kills, pauses and restarts processes on the other machines through `skyreroute agent`. Every instance terminates itself after 3 hours as a cost cap.

`results/aws/` holds the Dec 12 run (code at the merge of #3); `results/aws/rep2/` repeats scaling and surge. `results/aws-final/` is a second full run on fresh instances that also includes E7 `worstcase` (`OUT=aws-final deploy/aws-bench.sh up|run all|fetch|down`; figures in `figures/aws-final/`). `OUT=<dir>` keeps a run apart from `results/aws/`, and `deploy/aws-bench.sh seed` copies an existing `scaling.json` to the load generator so a single capacity-dependent experiment can run without re-measuring. Figures: `.venv/bin/python analysis/plots.py results/aws figures/aws`. The full suite takes about 13 minutes; the whole session, including the repeat, ran 8 instances for about 22 minutes (roughly $0.30).
