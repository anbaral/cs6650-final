"""Build the presentation slides: report/final/SkyReroute_Slides.pdf (16:9, ~10 minutes)."""
import os, statistics as st, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import OUTDIR, ROOT, load, f0, rng, INK, INK2, ACC, RULE, TINT
from reportlab.lib import colors
from reportlab.lib.utils import ImageReader
from reportlab.pdfgen import canvas
from reportlab.platypus import Paragraph, Table, TableStyle
from reportlab.lib.styles import ParagraphStyle

W, H = 13.333 * 72, 7.5 * 72
M = 0.6 * 72
A1 = load("results", "aws", "summary.json")
A2 = load("results", "aws-final", "summary.json")
RJ = load("results", "aws", "rejoin.json") + load("results", "aws-final", "rejoin.json")
WC = load("results", "aws-final", "worstcase_summary.json")
EV = {k: load("results", "copilot", f"eval_{k}.json") for k in ("rules", "llm", "broken")
      if os.path.exists(os.path.join(ROOT, "results", "copilot", f"eval_{k}.json"))}
sc = {r["label"]: r["bookings_per_sec"] for r in A1["scaling"]}
sg = {("on" if r["admission"] else "off"): r for r in A1["surge"]}
fo = A1["failover"] + A2["failover"]
pr = [r for r in RJ if r["scenario"] == "pause_resume"]
fair = A1["fairness"]

body = ParagraphStyle("b", fontName="Helvetica", fontSize=17, leading=23, textColor=INK, spaceAfter=8)
small = ParagraphStyle("s", parent=body, fontSize=12, leading=15, textColor=INK2)
cell = ParagraphStyle("c", parent=body, fontSize=15, leading=19, spaceAfter=0)
cellb = ParagraphStyle("cb", parent=cell, fontName="Helvetica-Bold")

c = canvas.Canvas(os.path.join(OUTDIR, "SkyReroute_Slides.pdf"), pagesize=(W, H))
c.setTitle("SkyReroute: final presentation")
c.setAuthor("Ankit Baral, Soham Santra")
n = [0]


def slide(title, kicker=None):
    n[0] += 1
    if n[0] > 1:
        c.showPage()
    c.setFillColor(colors.white)
    c.rect(0, 0, W, H, fill=1, stroke=0)
    c.setFillColor(ACC)
    c.rect(0, H - 8, W, 8, fill=1, stroke=0)
    if kicker:
        c.setFont("Helvetica-Bold", 12)
        c.setFillColor(ACC)
        c.drawString(M, H - 0.75 * 72, kicker.upper())
    c.setFont("Helvetica-Bold", 30)
    c.setFillColor(INK)
    c.drawString(M, H - 1.25 * 72, title)
    c.setFont("Helvetica", 10)
    c.setFillColor(INK2)
    c.drawString(M, 0.35 * 72, "SkyReroute · CS6650 final project · Ankit Baral, Soham Santra")
    c.drawRightString(W - M, 0.35 * 72, str(n[0]))


def text(paras, x, y, w, style=body):
    for t in paras:
        p = Paragraph(t, style)
        _, h = p.wrap(w, H)
        p.drawOn(c, x, y - h)
        y -= h + style.spaceAfter
    return y


def bullets(items, x, y, w, style=body):
    return text([f"•&nbsp;&nbsp;{t}" for t in items], x, y, w, style)


def img(path, x, y_top, w):
    p = os.path.join(ROOT, path)
    iw, ih = ImageReader(p).getSize()
    h = w * ih / iw
    c.drawImage(p, x, y_top - h, w, h, mask="auto")
    return y_top - h


def table(rows, x, y, widths):
    data = [[Paragraph(str(v), cellb if i == 0 else cell) for v in r] for i, r in enumerate(rows)]
    t = Table(data, colWidths=widths)
    style = [("LINEBELOW", (0, 0), (-1, 0), 1, INK2), ("VALIGN", (0, 0), (-1, -1), "TOP"),
             ("TOPPADDING", (0, 0), (-1, -1), 5), ("BOTTOMPADDING", (0, 0), (-1, -1), 5)]
    for i in range(2, len(rows), 2):
        style.append(("BACKGROUND", (0, i), (-1, i), TINT))
    t.setStyle(TableStyle(style))
    _, h = t.wrap(W, H)
    t.drawOn(c, x, y - h)
    return y - h


TOP = H - 1.65 * 72
CW = W - 2 * M

# 1 title
n[0] += 1
c.setFillColor(colors.white); c.rect(0, 0, W, H, fill=1, stroke=0)
c.setFillColor(ACC); c.rect(0, 0, 0.35 * 72, H, fill=1, stroke=0)
c.setFont("Helvetica-Bold", 54); c.setFillColor(INK); c.drawString(1.2 * 72, H / 2 + 40, "SkyReroute")
c.setFont("Helvetica", 24); c.setFillColor(INK2)
c.drawString(1.2 * 72, H / 2 - 5, "A disruption-first airline booking service")
c.setFont("Helvetica", 16)
c.drawString(1.2 * 72, H / 2 - 60, "Ankit Baral · Soham Santra   |   CS6650 Building Scalable Distributed Systems · December 2026")
c.drawString(1.2 * 72, H / 2 - 85, "github.com/anbaral/cs6650-final")

# 2 problem
slide("When a hub melts down, booking systems fail exactly when needed", "Why we built it")
bullets(["Southwest, Dec 2022: ~16,900 cancellations; a record $140M DOT penalty. Delta after CrowdStrike, Jul 2024: ~7,000 cancellations over five days.",
         "Stranded passengers all retry in the same few minutes. Three things go wrong:",
         "&nbsp;&nbsp;&nbsp;&nbsp;<b>Overselling</b>: replicas disagree on who owns a seat",
         "&nbsp;&nbsp;&nbsp;&nbsp;<b>Collapse</b>: queues and retries push the core past capacity, so throughput falls",
         "&nbsp;&nbsp;&nbsp;&nbsp;<b>Unfairness</b>: whoever refreshes fastest wins, not whoever needs the seat most",
         "<b>SkyReroute treats the disruption as the main design case</b>, and we measured each failure mode on AWS."], M, TOP, CW)

# 3 architecture
slide("Architecture", "What we built")
y = bullets(["<b>Gateway</b>: flight → shard routing, priority <b>waiting room</b>, deadline propagation, heartbeat failure detector",
             "<b>Shards</b> of 3 replicas: one leader; a write is acknowledged once a <b>majority</b> stores it; seat holds with TTL; idempotency cache",
             "<b>Fence-then-promote</b> failover: epochs act like Raft terms; old leaders cannot commit and rejoin by truncating",
             "<b>Cancellation stream</b> → priority rebooking engine → notifications",
             "<b>Disruption Copilot</b>: read-only; metrics + events → LLM (rules as fallback) → what is wrong and what to do",
             "One Go binary, standard library only. Prometheus metrics everywhere; Grafana dashboard.",
             "<b>AWS:</b> 8 × c5.large, each shard's replicas in 3 different AZs; separate gateway and load-generator hosts"], M, TOP, CW, ParagraphStyle("b2", parent=body, fontSize=16, leading=21))

# 4 E1
slide(f"E1 · Sharding scales almost linearly, except for a hot spot", "Experiment 1: scaling")
img("figures/aws/e1_scaling.png", M, TOP + 5, 8.0 * 72)
text([f"<b>{f0(sc['uniform-1'])} → {f0(sc['uniform-8'])}</b> bookings/s, 1 → 8 shards: <b>{sc['uniform-8']/(8*sc['uniform-1'])*100:.0f}%</b> of linear.",
      f"Hot spot on 4 shards: <b>{f0(sc['hotspot-4'])}/s</b>, the same as one shard.",
      "Tradeoff: one leader per shard buys exact answers and caps per-shard throughput. Shards recover it, except for a hot flight."],
     M + 8.3 * 72, TOP, CW - 8.3 * 72, ParagraphStyle("b3", parent=body, fontSize=15, leading=20))

# 5 E2
o, w = sg["off"], sg["on"]
slide("E2 · A waiting room keeps the core productive in a 3× surge", "Experiment 2: surge")
img("figures/aws/e2_surge.png", M, TOP + 5, 8.0 * 72)
text([f"<b>Without</b>: goodput collapses; {f0(o['client_timeouts'])} timeouts; {f0(o['wasted_work'])} bookings finished for clients who had left.",
      f"<b>With</b>: runs at capacity, 0 timeouts, healthy <b>{w['recovery_s_after_spike']} s</b> after the surge (vs. {o['recovery_s_after_spike']} s).",
      "Fixed on the way: a second collapse when thousands of orphaned holds expired at once (now batched)."],
     M + 8.3 * 72, TOP, CW - 8.3 * 72, ParagraphStyle("b3", parent=body, fontSize=15, leading=20))

# 6 E3 + E4
ct = lambda m, k: A1["contention"][m][k] + A2["contention"][m][k]
slide("E3 / E4 · Never sell a seat twice, even across a failover", "Experiments 3 and 4: consistency and failover")
table([["", "Result (two AWS runs)"],
       ["E3: 200 seats, 1,500 passengers at once", f"SkyReroute: <b>0</b> double-sold in 10 trials. Any-replica baseline: <b>{rng(ct('naive','double_sold_seats'))}</b> seats sold twice per trial"],
       ["E4: kill a shard leader under load", f"promoted in <b>{rng([x['promoted_after_ms'] for x in fo])} ms</b>; client gap {rng([x['client_gap_ms'] for x in fo])} ms; <b>0</b> lost of {f0(sum(x['acked_bookings'] for x in fo))}"],
       ["E4b: freeze the leader, resume it, write to it", f"<b>0 of {f0(sum(r['stale_leader_write_attempts'] for r in pr))}</b> stale-leader writes acknowledged; it rejoins in ≤{max(r['catchup_ms'] for r in pr)/1000:.1f} s"],
       ["E4b: kill 2 of 3 replicas", "promotion <b>refused</b> every time; that shard stops, the others keep booking"]],
      M, TOP, [4.3 * 72, CW - 4.3 * 72])
text(["Planned etcd leases; built <b>fence-then-promote</b> instead: same safety for our failure model, ~250 ms failover, no extra cluster. Cost: the gateway is a single coordinator."], M, 1.75 * 72, CW, small)

# 7 E5
slide("E5 · Priority rebooking: fair by need, and someone pays", "Experiment 5: fairness")
img("figures/aws/e5_fairness.png", M, TOP + 5, 8.0 * 72)
fm = lambda pol, p, k: st.mean(fair[f"{pol}_P{p}"][k])
text([f"900 stranded passengers, 360 same-day seats.",
      f"P0 same-day: <b>{fm('priority',0,'same'):.0f}%</b> vs. {fm('fcfs',0,'same'):.0f}% first-come-first-served; wait {fm('fcfs',0,'wait'):.1f} s → {fm('priority',0,'wait'):.1f} s.",
      f"Flexible P2 passengers pay: {fm('priority',2,'same'):.0f}% same-day."],
     M + 8.3 * 72, TOP, CW - 8.3 * 72, ParagraphStyle("b3", parent=body, fontSize=15, leading=20))

# observability
slide("Observability: seeing an incident as it happens", "Platform")
img("figures/grafana_dashboard.png", M, TOP + 10, 6.3 * 72)
text(["Every process exports Prometheus metrics; Prometheus + Grafana in Docker Compose (<font face='Courier'>deploy/observability</font>).",
      "<b>bench demo</b> plays a script: a 1.8× surge, then a leader crash on shard 1, then a frozen leader on shard 2.",
      "The live Copilot reported, in order: <i>overload → add capacity</i>; <i>leader failover on shard 1</i>; <i>failover + stale leader rejoined on shard 2 → inspect old leader host</i>.",
      "Gateway trace ids and failover events (<font face='Courier'>/events</font>) tie a client request to the shard that served it."],
     M + 6.6 * 72, TOP, CW - 6.6 * 72, ParagraphStyle("b3", parent=body, fontSize=14, leading=18.5))

# 8 E6
LLM_FINDING = "Local 3B model (Bedrock is blocked in Learner Lab)"
if "llm" in EV:
    pc = {x["condition"]: x for x in EV["llm"]["per_condition"]}
    tot = lambda k: pc[k]["tp"] + pc[k]["fn"]
    LLM_FINDING = (f"The local 3B model (Bedrock is blocked in Learner Lab) reads events, not numbers: <b>{pc['leader_failover']['tp']}/{tot('leader_failover')}</b> failovers found, "
                   f"<b>{pc['overload']['tp']}/{tot('overload')}</b> overloads, <b>{pc['hot_shard']['tp']}/{tot('hot_shard')}</b> hot shards")
slide("E6 · Copilot: the LLM explains, code decides", "Experiment 6: AI copilot")
if EV:
    rows = [["", "Conditions right", "Actions right", "p50 latency", "Fallback"]]
    for k, name in (("rules", "Rules only"), ("llm", "Local LLM"), ("broken", "LLM down")):
        if k in EV:
            e = EV[k]
            rows.append([name, f"{e['exact_conditions_pct']:.0f}%", f"{e['actions_pct']:.0f}%", f"{e['latency_p50_ms']:,.0f} ms", f"{e['fallback_pct']:.0f}%"])
    y = table(rows, M, TOP, [2.6 * 72, 2.2 * 72, 2.0 * 72, 2.0 * 72, 1.6 * 72])
else:
    y = TOP
bullets(["Off the booking path: a read-only process reads /metrics and failover events → ~3.6 KB digest → fixed list of conditions and actions",
         "33 incidents staged on a live cluster (11 scenarios incl. 2 held out); every answer is checkable",
         LLM_FINDING,
         "A hung model or a bad answer falls back to rules within the timeout; polling 10×/s did not move booking p99"], M, y - 12, CW,
        ParagraphStyle("b4", parent=body, fontSize=15, leading=20))

# 9 E7
w0 = [r for r in WC if not r["admission"]]; w1 = [r for r in WC if r["admission"]]
col = lambda rs, k: [r[k] for r in rs]
slide("E7 · Everything at once: safe, but a hot flight is the real limit", "Experiment 7: hub meltdown")
img("figures/aws-final/e7_worstcase.png", M, TOP + 10, 6.6 * 72)
text(["Hot spot + 2× surge + frozen leader + abandoned holds, on AWS.",
      f"<b>0</b> lost, <b>0</b> double-sold, <b>0 of {f0(sum(col(WC,'stale_leader_write_attempts')))}</b> stale writes acknowledged.",
      f"Waiting room: hot-shard surge bookings {rng(col(w0,'hot_surge_booked'))} → <b>{rng(col(w1,'hot_surge_booked'))}</b>; timeouts ~{f0(st.mean(col(w0,'client_timeouts')))} → {rng(col(w1,'client_timeouts'))}.",
      f"But P0 surge success only <b>{rng(col(w1,'P0_surge_success_pct'))}%</b>: one leader owns every seat of a hot flight. Next step: split hot flights across leaders."],
     M + 6.9 * 72, TOP, CW - 6.9 * 72, ParagraphStyle("b3", parent=body, fontSize=15, leading=20))

# 10 process
slide("How we worked", "Project management")
bullets(["Split by failure mode: Soham owned the inventory core (replication, fencing, failover; E3/E4/E4b/E7); Ankit owned the gateway, waiting room, rebooking, platform, AWS and the Copilot (E1/E2/E5/E6)",
         "Each was the other's reviewer: every change through a pull request; review found real bugs (idle leaders stepping down, a /status lock stall)",
         "Every number in a report is read from committed JSON by a script",
         "Changed course when evidence said so: etcd → fence-then-promote; Terraform/Kinesis → one teardown-safe EC2 script; Bedrock blocked → a local model behind the same interface",
         "Cut: OpenTelemetry/Jaeger and k6 (our open-loop generator and per-shard metrics did the job)"], M, TOP, CW, ParagraphStyle("b5", parent=body, fontSize=16, leading=21))

# 11 lessons
slide("What we learned", "Takeaways")
bullets(["<b>Overload is a design problem at the edge</b>: refusing early beats serving late (E2, E7)",
         "<b>Consistency has a measurable price and a measurable payoff</b>: a per-shard ceiling (E1) for zero oversells (E3)",
         "<b>Fast failure detection is safe only with fencing</b>: the zero in E4b is the result that matters",
         "<b>Sharding cannot fix a hot key</b>: E1 and E7 hit the same wall",
         "<b>Use the LLM for explanation, not decisions</b>: fixed outputs, a validator, a timeout and a deterministic fallback (E6)",
         "Limits: single coordinator; simulated 5 ms disk; process faults only, no network partitions"], M, TOP, CW)

c.save()
print("wrote", os.path.join(OUTDIR, "SkyReroute_Slides.pdf"), f"({n[0]} slides)")
