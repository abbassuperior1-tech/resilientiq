"""ResilientIQ gateway V2: MQTT consumer -> SQLite (idempotent), dead-letter, recovery tracking, adaptive rate control, REST API + dashboard."""
import heapq, hmac, itertools, json, logging, math, os, queue, re, sqlite3, subprocess, sys, threading, time
from collections import deque
from contextlib import asynccontextmanager, closing
from typing import Literal, Optional, Union
import paho.mqtt.client as mqtt
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel, Field, field_validator

E = os.getenv
DB_PATH, HOST, PORT = E("RIQ_DB", "riq.db"), E("MQTT_HOST", "localhost"), int(E("MQTT_PORT", "1883"))
MQTT_USER, MQTT_PASS, MQTT_TLS_CA = E("MQTT_USER", ""), E("MQTT_PASS", ""), E("MQTT_TLS_CA", "")
API_TOKEN, RATE_POSTS = E("RIQ_API_TOKEN", ""), int(E("RIQ_RATE_POSTS", "60"))      # token empty = open dev mode
LATE_S, ALERT_BONUS, DEAD_LETTER = float(E("RIQ_LATE_S", "2")), float(E("RIQ_ALERT_BONUS", "2")), E("RIQ_DEADLETTER", "deadletter.jsonl")
ENV_MODE, RETENTION_DAYS, MAX_BODY = E("RIQ_ENV", "development"), float(E("RIQ_RETENTION_DAYS", "30")), int(E("RIQ_MAX_BODY", "65536"))
RECOVERY_QUIET_S, RECOVERY_IDLE_S = float(E("RIQ_RECOVERY_QUIET_S", "2")), float(E("RIQ_RECOVERY_IDLE_S", "10"))
SENSOR_DRAIN = float(E("RIQ_SENSOR_DRAIN_S", "25")); SCHEMA_VERSION = 2
SYNC, RETRY_BASE, MAX_SENSORS = E("RIQ_SYNC", "FULL").upper(), float(E("RIQ_RETRY_BASE", "0.2")), int(E("RIQ_MAX_SENSORS", "50"))
if SYNC not in ("FULL", "NORMAL"): raise ValueError("RIQ_SYNC must be FULL or NORMAL")
IDP = r"^[A-Za-z0-9_-]{1,40}$"
logging.basicConfig(level=logging.INFO, format='{"ts":"%(asctime)s","lvl":"%(levelname)s","msg":%(message)s}'); log = logging.getLogger("riq")
SCHEMA = """
CREATE TABLE IF NOT EXISTS messages(id TEXT PRIMARY KEY, run TEXT, device TEXT, seq INT, kind TEXT, value TEXT, qos INT, sent_ts REAL, stored_ts REAL, late INT);
CREATE TABLE IF NOT EXISTS arrivals(n INTEGER PRIMARY KEY, msg_id TEXT, recv_ts REAL, dup INT, qos INT);
CREATE TABLE IF NOT EXISTS events(n INTEGER PRIMARY KEY, ts REAL, type TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS experiments(n INTEGER PRIMARY KEY, ts REAL, name TEXT, config TEXT, result TEXT);
CREATE TABLE IF NOT EXISTS quarantine(n INTEGER PRIMARY KEY, ts REAL, kind TEXT, topic TEXT, qos INT, reason TEXT, payload TEXT);
CREATE INDEX IF NOT EXISTS ix_run ON messages(run, device, seq);
CREATE INDEX IF NOT EXISTS ix_arr ON arrivals(msg_id);
"""

def connect():
    c = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False); c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL"); c.execute(f"PRAGMA synchronous={SYNC}"); c.execute("PRAGMA busy_timeout=30000"); return c   # FULL: a committed (then ACKed) message survives OS crash / power loss

def migrate(c):
    """Schema versioning: CREATE IF NOT EXISTS is idempotent; user_version records the applied version (v2 added quarantine)."""
    c.executescript(SCHEMA); v = c.execute("PRAGMA user_version").fetchone()[0]
    if v > SCHEMA_VERSION: raise RuntimeError(f"database schema v{v} is newer than code v{SCHEMA_VERSION}")
    c.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

def check_config():
    """Production fails closed: no API token / MQTT credentials -> refuse to start."""
    if ENV_MODE != "production": return
    miss = [n for n, ok in (("RIQ_API_TOKEN (>=16 chars)", len(API_TOKEN) >= 16), ("MQTT_USER", bool(MQTT_USER)), ("MQTT_PASS", bool(MQTT_PASS))) if not ok]
    if miss: raise RuntimeError("production config incomplete: " + ", ".join(miss))

def ev(typ, detail=""):
    log.info(json.dumps(dict(event=typ, detail=str(detail)[:200])))
    try:
        with closing(connect()) as c, c: c.execute("INSERT INTO events(ts,type,detail) VALUES(?,?,?)", (time.time(), typ, str(detail)))
    except Exception as e: log.error(json.dumps(f"event write failed: {e!r}"))

class Msg(BaseModel):
    device: str = Field(pattern=IDP); run: str = Field(pattern=IDP); seq: int = Field(ge=0, le=2**53)
    kind: Literal["telemetry", "alert"]; ts: float = Field(allow_inf_nan=False); value: Optional[Union[int, float, str]] = None
    @field_validator("value")
    @classmethod
    def _v(cls, v):
        if v is not None and (len(str(v)) > 64 or (isinstance(v, float) and not math.isfinite(v))): raise ValueError("bad value")
        return v

def quarantine(db, kind, topic, qos, reason, payload):
    with db: db.execute("INSERT INTO quarantine(ts,kind,topic,qos,reason,payload) VALUES(?,?,?,?,?,?)", (time.time(), kind, topic, qos, reason, bytes(payload)[:4096].decode("utf-8", "replace")))

def handle(db, payload, qos, topic=None):
    """Validate + persist in ONE transaction. id = run|device|seq ('|' cannot occur in ids). Invalid input is durably quarantined BEFORE the caller acks."""
    try: m = Msg.model_validate_json(payload)
    except Exception as e: quarantine(db, "malformed", topic, qos, type(e).__name__, payload); return "malformed"
    if topic is not None and topic.split("/") != ["riq", m.device, m.kind]:
        quarantine(db, "malformed", topic, qos, "topic_payload_mismatch", payload); return "malformed"
    now, mid = time.time(), f"{m.run}|{m.device}|{m.seq}"
    with db:   # commit happens BEFORE the MQTT ack; any exception rolls back both inserts
        cur = db.execute("INSERT OR IGNORE INTO messages VALUES(?,?,?,?,?,?,?,?,?,?)", (mid, m.run, m.device, m.seq, m.kind, json.dumps(m.value), qos, m.ts, now, int(now - m.ts > LATE_S)))
        dup = cur.rowcount == 0
        db.execute("INSERT INTO arrivals(msg_id,recv_ts,dup,qos) VALUES(?,?,?,?)", (mid, now, int(dup), qos))
    S.last_delay = now - m.ts
    return "duplicate" if dup else "stored"

class State:
    cl = None; state = "starting"; priority = True; adapt = False; proc_ms = 0; mult = 1; gen = 0
    lost_t = outage_t = recon_t = None; recovering = False; since = 0; stored = 0; dead = 0; stale_acks = 0; sensors = None; outstanding = 0; dl_failures = 0
    last_delay = 1e9; last_msg = 0.0; hi, lo = 60, 15; last_adapt = 0   # thresholds < broker max_inflight (100)
S = State(); PQ = queue.PriorityQueue(); CNT = itertools.count(); HIST = deque(maxlen=300); OLK = threading.Lock(); STOP = threading.Event(); THREADS = []

def enqueue(msg, gen=None):
    """Aging priority: alerts are served up to ALERT_BONUS s 'earlier' than telemetry, so telemetry waiting longer than that cannot starve."""
    k = time.monotonic() - (ALERT_BONUS if (msg.topic.endswith("/alert") and S.priority) else 0)
    with OLK: S.outstanding += 1   # in-flight accounting: counted from enqueue until acked/quarantined
    PQ.put((k, next(CNT), msg, S.gen if gen is None else gen))

def settle():
    with OLK: S.outstanding = max(0, S.outstanding - 1)

def start_client():
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="riq-gateway", clean_session=False, manual_ack=True)
    if MQTT_USER: c.username_pw_set(MQTT_USER, MQTT_PASS)
    if MQTT_TLS_CA: c.tls_set(ca_certs=MQTT_TLS_CA)
    def on_connect(cl, u, f, rc, p):
        S.gen += 1   # new connection => packet ids restart; older deliveries can no longer be acked
        if rc != 0: ev("mqtt_connect_refused", str(rc)); return
        cl.subscribe([("riq/+/telemetry", 2), ("riq/+/alert", 2)]); S.state = "connected"; ev("mqtt_connected", "CONNACK ok, persistent session, SUBSCRIBE qos2")
        if S.lost_t:   # any loss (manual, broker restart, network) -> recovery tracking starts at reconnect
            S.outage_t, S.recon_t, S.lost_t, S.since, S.recovering, S.last_delay = S.lost_t, time.time(), None, 0, True, 1e9; ev("recovery_started", "backlog replay expected")
    def on_disconnect(cl, u, f, rc, p):
        S.gen += 1
        if S.state == "connected": S.state, S.lost_t = "reconnecting", time.time(); ev("mqtt_connection_lost", f"rc={rc}")
    c.on_connect, c.on_disconnect, c.on_message = on_connect, on_disconnect, lambda cl, u, msg: enqueue(msg)
    c.reconnect_delay_set(1, 16); c.connect_async(HOST, PORT); c.loop_start(); S.cl = c

def ack(msg, gen):
    """Ack only on the SAME connection that delivered it: packet ids are per-connection, a stale ack could ack another message."""
    if msg.qos == 0: return
    if gen != S.gen: S.stale_acks += 1; return   # broker will redeliver; dedup handles it
    try: S.cl.ack(msg.mid, msg.qos)
    except Exception as e: ev("ack_failed", repr(e))

def process(msg, db, gen=None):
    """Persist, THEN ack. A processing/DB failure returns False and is NOT acked."""
    try:
        if handle(db, msg.payload, msg.qos, msg.topic) != "malformed": S.stored += 1; S.since += 1
        S.last_msg = time.time()
    except Exception as e: ev("worker_error", repr(e)); return False
    ack(msg, S.gen if gen is None else gen); return True

def dead_letter(msg, gen, why):
    """Durable DB record (file fallback); only after one succeeds is the message acked. If both fail this raises and the caller retains the message."""
    try:
        with closing(connect()) as c: quarantine(c, "dead", msg.topic, msg.qos, why, msg.payload)
    except Exception:
        with open(DEAD_LETTER, "a") as f:
            f.write(json.dumps(dict(ts=time.time(), topic=msg.topic, qos=msg.qos, payload=msg.payload.decode("utf-8", "replace"), why=why)) + "\n"); f.flush(); os.fsync(f.fileno())
    S.dead += 1; ev("dead_letter", why); ack(msg, gen)

def worker():
    db, tries, delayed = connect(), {}, []   # delayed: heap of (due, n, key, msg, gen) -- retries never block the loop
    while not STOP.is_set():
        now = time.monotonic()
        while delayed and delayed[0][0] <= now:
            _, n, key, msg, gen = heapq.heappop(delayed); PQ.put((key, n, msg, gen))
        try: key, n, msg, gen = PQ.get(timeout=min(0.5, max(0.01, delayed[0][0] - now)) if delayed else 0.5)
        except queue.Empty: continue
        if S.proc_ms: time.sleep(S.proc_ms / 1000)   # simulated limited capacity (not real network shaping)
        try: ok = process(msg, db, gen)
        except Exception: ok = False
        if ok: tries.pop(n, None); settle(); continue
        tries[n] = k = tries.get(n, 0) + 1
        if k < 5: delay = RETRY_BASE * k
        else:
            try: dead_letter(msg, gen, "persist failed after 5 tries"); tries.pop(n); settle(); continue
            except Exception as e:   # cannot persist anywhere: keep (unacked), retry with capped exponential backoff, observable
                S.dl_failures += 1; ev("dead_letter_failed", repr(e)); delay = min(30, RETRY_BASE * 2.5 * 2 ** min(k - 5, 6))
        try: db.close()
        except Exception: pass
        db = connect(); heapq.heappush(delayed, (time.monotonic() + delay, n, key, msg, gen))
    db.close()

def adapt_step(depth, now):
    """Hysteresis: act only every >3 s; double multiplier above `hi`, halve it below `lo`."""
    if not (S.adapt and now - S.last_adapt > 3 and S.cl and S.state == "connected"): return
    new = min(8, S.mult * 2) if depth > S.hi else (max(1, S.mult // 2) if depth < S.lo and S.mult > 1 else S.mult)
    if new != S.mult: set_rate(new, f"queue_depth={depth}"); S.last_adapt = now

def _recovered(recovery_s, backlog):
    S.recovering = False
    ev("recovery_completed", json.dumps(dict(recovery_s=recovery_s, outage_s=round(S.recon_t - S.outage_t, 2), backlog=backlog)))

def recovery_check(depth):
    """Gateway-side heuristic, NOT a view of the broker queue. Recovered = reconnected AND queue empty AND nothing outstanding AND either
    (a) the newest processed message is no longer late (< LATE_S) or (b) no message was processed for RECOVERY_QUIET_S (backlog drained, no live traffic).
    If no message arrives at all after reconnect it completes with backlog=0 after RECOVERY_IDLE_S. Limits: recovery_s = reconnect -> LAST processed message
    (not the moment the check fired); a broker that is still about to deliver backlog after a quiet gap is declared recovered early; lateness uses the
    sensor clock, so it is only valid when sensors and gateway share a clock."""
    if not (S.recovering and S.state == "connected" and depth == 0 and S.outstanding == 0): return
    now = time.time()
    if S.since > 0 and (S.last_delay < LATE_S or now - S.last_msg > RECOVERY_QUIET_S): _recovered(round(S.last_msg - S.recon_t, 2), S.since)
    elif S.since == 0 and now - S.recon_t > RECOVERY_IDLE_S: _recovered(0.0, 0)

def purge(days=None, now=None):
    """Retention: delete rows older than RETENTION_DAYS from every growing table."""
    cut = (now or time.time()) - 86400 * (RETENTION_DAYS if days is None else days)
    with closing(connect()) as c, c: return {t: c.execute(f"DELETE FROM {t} WHERE {col}<?", (cut,)).rowcount for t, col in (("arrivals", "recv_ts"), ("messages", "stored_ts"), ("events", "ts"), ("experiments", "ts"), ("quarantine", "ts"))}

def integrity(path=None):
    with closing(sqlite3.connect(path or DB_PATH)) as c: return c.execute("PRAGMA integrity_check").fetchone()[0]

def backup(dest):
    """Online consistent backup (sqlite backup API) + integrity verification of the copy."""
    with closing(connect()) as src, closing(sqlite3.connect(dest)) as dst: src.backup(dst)
    r = integrity(dest)
    if r != "ok": raise RuntimeError(f"backup failed integrity_check: {r}")
    return dest

def restore(src):
    if integrity(src) != "ok": raise RuntimeError("refusing to restore: source fails integrity_check")
    with closing(sqlite3.connect(src)) as s, closing(connect()) as d: s.backup(d)
    if integrity() != "ok": raise RuntimeError("restored database fails integrity_check")

def monitor():
    prev, last_purge = 0, 0
    while not STOP.wait(1):
        try:
            depth = PQ.qsize(); HIST.append(dict(ts=time.time(), depth=depth, rate=S.stored - prev, mult=S.mult)); prev = S.stored
            recovery_check(depth); adapt_step(depth, time.time())
            if time.time() - last_purge > 3600: last_purge = time.time(); ev("retention_purge", json.dumps(purge()))
        except Exception as e: log.error(json.dumps(f"monitor error: {e!r}"))

def set_rate(m, why):
    S.mult, S.last_adapt = m, time.time(); ev("adapt_rate", f"multiplier x{m} ({why})")
    if S.cl: S.cl.publish("riq/control/rate", str(m), qos=1, retain=True)

def sensor_env():
    e = dict(os.environ)
    for k in ("RIQ_API_TOKEN", "MQTT_USER", "MQTT_PASS"): e.pop(k, None)   # sensors never see the API token or gateway credentials
    return e   # MQTT_SENSOR_SECRET stays: each sensor derives its OWN username/password from it

def stop_sensors():
    """SIGTERM -> sensors drain their outbox (own deadline). We wait up to SENSOR_DRAIN and REPORT the outcome; we never SIGKILL a still-draining sensor."""
    p = S.sensors
    if not (p and p.poll() is None): return dict(stopped=True, running=False)
    p.terminate()
    try: p.wait(SENSOR_DRAIN); return dict(stopped=True, returncode=p.returncode)
    except subprocess.TimeoutExpired: return dict(stopped=False, note="still draining its durable outbox; pending messages stay on disk and resume on next start")

@asynccontextmanager
async def lifespan(app):
    check_config()
    with closing(connect()) as c: migrate(c)
    STOP.clear(); S.state = "starting"; start_client()
    THREADS[:] = [threading.Thread(target=f, daemon=True, name=f.__name__) for f in (worker, monitor)]; [t.start() for t in THREADS]
    yield
    STOP.set(); ev("sensors_shutdown", json.dumps(stop_sensors())); [t.join(5) for t in THREADS]; ev("gateway_shutdown", json.dumps(dict(outstanding=S.outstanding, queued=PQ.qsize(), note="unacked messages are redelivered by the broker")))   # graceful: stop workers (unacked msgs are redelivered), stop sensors (outbox is durable)
    if S.cl:
        try: S.cl.disconnect(); S.cl.loop_stop()
        except Exception: pass

BUCKET = {}
def guard(request: Request):
    if request.url.path in ("/", "/api/health", "/api/ready"): return
    if API_TOKEN:
        got = request.headers.get("x-api-key") or request.headers.get("authorization", "").removeprefix("Bearer ")
        if not hmac.compare_digest(got.encode(), API_TOKEN.encode()): raise HTTPException(401, "missing or invalid API token")
    if request.method == "POST":   # sliding-window rate limit on state-changing calls: RATE_POSTS per 10 s per client
        q = BUCKET.setdefault(request.client.host if request.client else "?", deque()); now = time.monotonic()
        while q and now - q[0] > 10: q.popleft()
        if len(q) >= RATE_POSTS: raise HTTPException(429, "rate limit exceeded")
        q.append(now)

api = FastAPI(title="ResilientIQ", lifespan=lifespan, dependencies=[Depends(guard)])

class BodyLimit:
    """Pure ASGI: counts real body bytes (also chunked / no Content-Length). Over MAX_BODY -> 413 and the request is aborted."""
    def __init__(self, app): self.app = app
    async def __call__(self, scope, receive, send):
        if scope["type"] != "http": return await self.app(scope, receive, send)
        st = dict(n=0, done=False)
        async def reject():
            if not st["done"]:
                st["done"] = True; body = b'{"detail":"request too large"}'
                await send(dict(type="http.response.start", status=413, headers=[(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode())])); await send(dict(type="http.response.body", body=body))
        async def limited():
            m = await receive()
            if m["type"] == "http.request":
                st["n"] += len(m.get("body", b""))
                if st["n"] > MAX_BODY: await reject(); return dict(type="http.disconnect")
            return m
        async def guarded(m):
            if not st["done"]: await send(m)
        cl = dict(scope["headers"]).get(b"content-length")
        if cl and cl.isdigit() and int(cl) > MAX_BODY: return await reject()
        try: await self.app(scope, limited, guarded)
        except Exception:
            if not st["done"]: raise
def rows(sql, a=()):
    with closing(connect()) as c: return [dict(r) for r in c.execute(sql, a)]

@api.get("/")
def index(): return FileResponse(os.path.join(os.path.dirname(__file__), "static", "index.html"))
def workers_ok(): return bool(THREADS) and all(t.is_alive() for t in THREADS)
@api.get("/api/health")   # liveness: process + worker threads only
def health():
    ok = workers_ok(); return JSONResponse(dict(app="ok" if ok else "degraded", workers=[t.is_alive() for t in THREADS]), 200 if ok else 503)
@api.get("/api/ready")    # readiness: workers + broker connection + database writable
def ready():
    try:
        with closing(connect()) as c: c.execute("BEGIN IMMEDIATE"); c.execute("ROLLBACK")   # can we take the write lock? (no rows written)
        db_ok = True
    except Exception: db_ok = False
    ok = workers_ok() and S.state == "connected" and db_ok
    return JSONResponse(dict(ready=ok, broker=S.state, workers=workers_ok(), database=db_ok), 200 if ok else 503)

def pct(l, p): return round(l[min(len(l) - 1, math.ceil(p / 100 * len(l)) - 1)], 4) if l else None   # nearest-rank percentile

def run_metrics(run):
    m = rows("SELECT kind, stored_ts-sent_ts AS lat, late, device, seq FROM messages WHERE run=?", (run,))
    arr = rows("SELECT dup FROM arrivals WHERE substr(msg_id,1,?)=?", (len(run) + 1, run + "|"))   # prefix match, no LIKE wildcards
    miss = rows("SELECT SUM(mx+1-n) AS x FROM (SELECT MAX(seq) mx, COUNT(*) n FROM messages WHERE run=? GROUP BY device)", (run,))[0]["x"] or 0
    def stat(k):
        l = sorted(r["lat"] for r in m if r["kind"] == k)
        return dict(n=len(l), avg=round(sum(l) / len(l), 4) if l else None, p50=pct(l, 50), p95=pct(l, 95), p99=pct(l, 99), max=round(l[-1], 4) if l else None)
    w = rows("SELECT MIN(stored_ts) a, MAX(stored_ts) b FROM messages WHERE run=?", (run,))[0]
    return dict(first_stored=w["a"], last_stored=w["b"], unique=len(m), arrivals=len(arr), duplicates=sum(a["dup"] for a in arr), gaps=int(miss), delayed=sum(r["late"] for r in m), telemetry=stat("telemetry"), alert=stat("alert"))

@api.get("/api/run/{run}")
def run_(run: str):
    if not re.match(IDP, run): raise HTTPException(422, "invalid run id")
    return run_metrics(run)

@api.get("/api/summary")
def summary():
    t = rows("SELECT COUNT(*) n, SUM(late) late, SUM(kind='alert') al FROM messages")[0]
    a = rows("SELECT COUNT(*) n, SUM(dup) d FROM arrivals")[0]
    gaps = rows("SELECT SUM(mx+1-n) x FROM (SELECT MAX(seq) mx, COUNT(*) n FROM messages GROUP BY run, device)")[0]["x"] or 0
    return dict(broker=S.state, queue_depth=PQ.qsize(), unique=t["n"], late=t["late"] or 0, alerts=t["al"] or 0, arrivals=a["n"], duplicates=a["d"] or 0, dead=S.dead, dl_failures=S.dl_failures, outstanding=S.outstanding, quarantined=rows("SELECT COUNT(*) n FROM quarantine")[0]["n"], stale_acks=S.stale_acks,
                gaps=int(gaps), mult=S.mult, adapt=S.adapt, priority=S.priority, proc_ms=S.proc_ms, recovering=S.recovering,
                devices=rows("SELECT run, device, MAX(seq) seq, COUNT(*) n, MAX(stored_ts) last, (SELECT value FROM messages m2 WHERE m2.run=m.run AND m2.device=m.device AND kind='telemetry' ORDER BY stored_ts DESC LIMIT 1) val FROM messages m WHERE run=(SELECT run FROM messages ORDER BY stored_ts DESC LIMIT 1) GROUP BY run, device"))

@api.get("/api/messages")
def messages(limit: int = 40, kind: Literal["", "telemetry", "alert"] = ""):
    return rows("SELECT * , stored_ts-sent_ts AS delay FROM messages WHERE (?='' OR kind=?) ORDER BY stored_ts DESC LIMIT ?", (kind, kind, max(1, min(limit, 500))))
@api.get("/api/events")
def events(limit: int = 30): return rows("SELECT * FROM events ORDER BY n DESC LIMIT ?", (max(1, min(limit, 500)),))
@api.get("/api/history")
def history(): return list(HIST)

@api.post("/api/gateway/disconnect")
def disconnect():
    if S.state != "connected": raise HTTPException(409, "gateway is not connected")
    S.state, S.lost_t = "disconnected", time.time(); ev("gateway_disconnected", "controlled DISCONNECT; broker queues QoS1/2 for persistent session")
    S.cl.disconnect(); S.cl.loop_stop(); return dict(ok=True)

@api.post("/api/gateway/reconnect")
def reconnect():
    if S.state != "disconnected": raise HTTPException(409, "gateway was not manually disconnected")
    ev("gateway_reconnecting", "new CONNECT with clean_session=False; broker replays backlog"); start_client(); return dict(ok=True)

class Config(BaseModel):
    proc_ms: Optional[int] = Field(None, ge=0, le=5000); priority: Optional[bool] = None; adapt: Optional[bool] = None
@api.post("/api/config")
def config(c: Config):
    d = c.model_dump(exclude_none=True)
    if "proc_ms" in d: S.proc_ms = d["proc_ms"]
    if "priority" in d: S.priority = d["priority"]
    if "adapt" in d:
        S.adapt = d["adapt"]
        if not S.adapt and S.mult != 1 and S.state == "connected": set_rate(1, "adaptation disabled")
    ev("config", json.dumps(d)); return summary()

@api.post("/api/alert")
def alert():
    if S.state != "connected": raise HTTPException(503, "gateway offline; cannot publish trigger")
    S.cl.publish("riq/control/trigger", "all", qos=1); return dict(ok=True)

class SensorStart(BaseModel):
    n: int = Field(4, ge=1, le=MAX_SENSORS); qos: int = Field(1, ge=0, le=2); interval: float = Field(1.0, ge=0.02, le=60); run: Optional[str] = Field(None, pattern=IDP)
@api.post("/api/sensors/start")
def sensors_start(c: SensorStart):
    if S.sensors and S.sensors.poll() is None: raise HTTPException(409, "sensors already running")
    cmd = [sys.executable, os.path.join(os.path.dirname(__file__), "sensors.py"), "--n", str(c.n), "--qos", str(c.qos), "--interval", str(c.interval)] + (["--run", c.run] if c.run else [])
    S.sensors = subprocess.Popen(cmd, env=sensor_env()); ev("sensors_started", c.model_dump_json()); return dict(ok=True)

@api.post("/api/sensors/stop")
def sensors_stop():
    r = stop_sensors(); ev("sensors_stopped", json.dumps(r)); return r

class ExperimentIn(BaseModel):
    name: str = Field(max_length=200); config: dict; result: dict
@api.get("/api/experiments")
def exps(): return rows("SELECT * FROM experiments ORDER BY n DESC LIMIT 50")
@api.post("/api/experiments")
def exp_save(c: ExperimentIn):
    with closing(connect()) as db, db: db.execute("INSERT INTO experiments(ts,name,config,result) VALUES(?,?,?,?)", (time.time(), c.name, json.dumps(c.config), json.dumps(c.result)))
    return dict(ok=True)

app = BodyLimit(api)   # ASGI entry point (uvicorn gateway:app)

if __name__ == "__main__":   # python gateway.py backup|restore|check <path>
    cmd, *a = sys.argv[1:]; {"backup": lambda: backup(a[0]), "restore": lambda: restore(a[0]), "check": lambda: print(integrity(a[0] if a else None))}[cmd]()
