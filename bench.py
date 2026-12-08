"""Measured benchmark against a running gateway + broker. Prints only measured values."""
from experiment import case
rows = [("qos0 steady", 0, None), ("qos1 steady", 1, None), ("qos2 steady", 2, None), ("qos1 3s outage", 1, (2, 3)), ("qos2 3s outage", 2, (2, 3))]
print(f"{'case':16}{'gen':>6}{'gw/s':>8}{'e2e/s':>8}{'p50':>8}{'p95':>8}{'p99':>8}{'loss%':>7}{'dup%':>6}{'recov_s':>8}")
for name, q, out in rows:
    r = case("bench", f"b{q}{'o' if out else 's'}", q, duration=6, interval=0.02, outage=out); t = r["telemetry_latency"]
    rec = [__import__("json").loads(e)["recovery_s"] for e in r["events"]]
    print(f"{name:16}{r['generated']:>6}{r['gateway_throughput_msg_s']:>8}{r['e2e_throughput_msg_s']:>8}{t['p50']:>8}{t['p95']:>8}{t['p99']:>8}{r['loss_pct']:>7}{r['dup_rate_pct']:>6}{(rec[0] if rec else '-'):>8}")
