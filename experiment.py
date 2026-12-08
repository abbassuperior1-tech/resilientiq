"""Reproducible experiments (need gateway API + Mosquitto running). Usage: python experiment.py [A|C|D|all]"""
import json, sys, threading, time, urllib.request
import os, tempfile
os.environ.setdefault('RIQ_OUTBOX', tempfile.mkdtemp())   # fresh sender outboxes per experiment session
from sensors import run_sensors
API = "http://localhost:8000"

def call(path, body=None):
    r = urllib.request.Request(API + path, data=json.dumps(body).encode() if body is not None else None, headers={"Content-Type": "application/json", "X-API-Key": os.getenv("RIQ_API_TOKEN", "")}, method="POST" if body is not None else "GET")
    return json.load(urllib.request.urlopen(r, timeout=20))

def case(name, label, qos, duration=8, interval=0.1, outage=None, proc_ms=0, adapt=False, priority=True, alert_every=0):
    run = f"{label}-{int(time.time())}"; call("/api/config", dict(proc_ms=proc_ms, adapt=adapt, priority=priority))
    time.sleep(2); t0 = time.time(); out = {}
    th = threading.Thread(target=lambda: out.update(run_sensors(run, 4, qos, interval, duration, alert_every))); th.start()
    if outage:
        time.sleep(outage[0]); call("/api/gateway/disconnect", {}); time.sleep(outage[1]); call("/api/gateway/reconnect", {})
    th.join(); last, stable = -1, 0
    for _ in range(90):   # wait for drain: queue empty and stored count unchanged for 3s
        s = call("/api/summary"); k = (s["unique"], s["queue_depth"]); stable = stable + 1 if (k == last and s["queue_depth"] == 0) else 0; last = k
        if stable >= 3: break
        time.sleep(1)
    m = call(f"/api/run/{run}"); hist = [h for h in call("/api/history") if h["ts"] >= t0]
    ev = [e for e in call("/api/events?limit=100") if e["ts"] >= t0 and e["type"] in ("recovery_completed", "gateway_disconnected", "adapt_rate")]
    # gateway_throughput = unique stored / (first stored -> last stored); e2e_throughput = unique stored / (workload start -> last stored)
    res = dict(label=label, qos=qos, generated=out["generated"], publish_attempts=out["attempted"], publish_acked=out["acked"], publish_handed_off=out["handed_off"], sender_pending=out["pending"], sender_dead=out["dead"], elapsed_s=round(time.time() - t0, 2), offered_msg_s=round(out["generated"] / duration, 1),
               gateway_throughput_msg_s=round(m["unique"] / (m["last_stored"] - m["first_stored"]), 1) if m["unique"] > 1 and m["last_stored"] > m["first_stored"] else None,
               e2e_throughput_msg_s=round(m["unique"] / (m["last_stored"] - t0), 1) if m["last_stored"] else None, loss_pct=round(100 - 100 * m["unique"] / out["generated"], 2), dup_rate_pct=round(100 * m["duplicates"] / max(m["arrivals"], 1), 2), unique_stored=m["unique"], arrivals=m["arrivals"], duplicates=m["duplicates"], missing=out["generated"] - m["unique"],
               delivery_pct=round(100 * m["unique"] / out["generated"], 2), delayed=m["delayed"], telemetry_latency=m["telemetry"], alert_latency=m["alert"],
               max_queue=max([h["depth"] for h in hist] or [0]), events=[e["detail"] for e in ev if e["type"] == "recovery_completed"], adapt_steps=sum(e["type"] == "adapt_rate" for e in ev))
    call("/api/experiments", dict(name=name, config=dict(label=label, qos=qos, outage=outage, proc_ms=proc_ms, adapt=adapt, priority=priority, duration=duration, sensors=4), result=res))
    call("/api/config", dict(proc_ms=0, adapt=False, priority=True)); print(json.dumps(res)); return res

def A():  # QoS comparison with identical workload + 3s gateway outage (also covers experiment B: outage/recovery)
    for q in (0, 1, 2): case("A: QoS comparison + gateway outage", f"qos{q}", q, outage=(3, 3))
def C():  # urgent alerts under load: priority queue vs FIFO
    for p in (False, True): case("C: urgent alerts under load", f"alert-{'prio' if p else 'fifo'}", 1, interval=0.05, proc_ms=25, priority=p, alert_every=20)
def D():  # adaptive vs fixed reporting under constrained capacity
    for a in (False, True): case("D: adaptive reporting", f"adapt-{'on' if a else 'off'}", 1, duration=15, interval=0.08, proc_ms=40, adapt=a, alert_every=25)

if __name__ == "__main__":
    w = sys.argv[1] if len(sys.argv) > 1 else "all"
    for k, f in dict(A=A, C=C, D=D).items():
        if w in (k, "all"): f()
