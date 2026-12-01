# SkyReroute — local prototype

Disruption-first airline booking service (CS6650 final project). Go standard library only.

```
go build -o bin/skyreroute ./cmd/skyreroute
./bin/skyreroute bench all -results results     # ~10 min; starts real multi-process clusters on 127.0.0.1:7100-7300
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python analysis/plots.py results       # -> figures/*.png, results/summary.json
.venv/bin/python report/build_report.py          # -> report/SkyReroute_HW9_Project_Liftoff.pdf
```

Single experiments: `bench scaling|surge|contention|failover|rejoin|fairness [-quick]`.
(`surge`, `failover` and `rejoin` read capacity from `results/scaling.json`, so run `scaling` first.)

| Path | What |
|---|---|
| internal/shard | replica: seat state machine, replicated log (Raft-style prev-index/epoch check, divergent-tail truncation on rejoin), epoch fencing, hold TTL reaper, idempotency; `naive` mode = Dynamo-style baseline. `go test -race ./internal/shard` |
| internal/gateway | routing, priority waiting room, heartbeat failover + promotion (needs a reachable majority; picks the most up-to-date log), trace IDs, /metrics, /events, /topology |
| internal/client | booking client: idempotency keys, capped exponential backoff with full jitter |
| internal/eventlog | in-memory event stream with consumer-group offsets (Kafka stand-in) |
| internal/rebook | FCFS vs priority rebooking engine |
| internal/bench | cluster launcher (kill / pause / resume / restart) + experiments E1–E5 and E4b `rejoin` (stale-leader fencing, restart catch-up, two-replica loss) with invariant audits |

Local numbers use a simulated 5 ms durable-write delay per replica; absolute values are illustrative.
