import json, os, sqlite3, threading, time, pytest
import gateway, sensors

@pytest.fixture(autouse=True)
def fresh(tmp_path, monkeypatch):
    monkeypatch.setattr(gateway, "DB_PATH", str(tmp_path / "t.db")); monkeypatch.setattr(gateway, "DEAD_LETTER", str(tmp_path / "dl.jsonl")); monkeypatch.setattr(gateway, "PORT", 1)
    monkeypatch.setattr(gateway, "ev", lambda *a, **k: None); monkeypatch.setattr(gateway, "RETRY_BASE", 0.005)
    S = gateway.S; S.cl, S.state, S.adapt, S.mult, S.priority, S.proc_ms, S.gen, S.dead, S.stale_acks = None, "starting", False, 1, True, 0, 0, 0, 0
    S.recovering, S.since, S.last_delay, S.outstanding, S.dl_failures = False, 0, 1e9, 0, 0
    while not gateway.PQ.empty(): gateway.PQ.get()
    c = gateway.connect(); c.executescript(gateway.SCHEMA); c.commit(); c.close(); yield

def msg(seq, kind="telemetry", run="t", dev="d", ts=None, value=1):
    return json.dumps(dict(device=dev, run=run, seq=seq, kind=kind, value=value, ts=time.time() if ts is None else ts)).encode()
class M:
    def __init__(s, payload, qos=1, topic="riq/d/telemetry", mid=1): s.payload, s.qos, s.topic, s.mid = payload, qos, topic, mid
class Cl:
    def __init__(s): s.acks = []
    def ack(s, mid, qos): s.acks.append(mid)

def test_id_collision_hyphenated_run_device():
    db = gateway.connect(); assert gateway.handle(db, msg(1, run="a-b", dev="c"), 1) == "stored" and gateway.handle(db, msg(1, run="a", dev="b-c"), 1) == "stored"
    assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 2

def test_run_metrics_no_prefix_or_wildcard_bleed():
    db = gateway.connect()
    for r in ("r1", "r1_x", "r1x"): gateway.handle(db, msg(0, run=r), 1)
    gateway.handle(db, msg(0, run="r1"), 1)   # duplicate of r1 only
    assert [gateway.run_metrics(r)["arrivals"] for r in ("r1", "r1_x", "r1x")] == [2, 1, 1] and gateway.run_metrics("r1")["duplicates"] == 1

def test_concurrent_processing_idempotent():
    def work(k):
        db = gateway.connect()
        for i in range(150): gateway.handle(db, msg(i, dev=f"d{k % 2}"), 1)   # 2 devices x 150 seqs, each delivered by 2 threads
    ts = [threading.Thread(target=work, args=(k,)) for k in range(4)]; [t.start() for t in ts]; [t.join() for t in ts]
    m = gateway.run_metrics("t"); assert (m["unique"], m["arrivals"], m["duplicates"], m["gaps"]) == (300, 600, 300, 0)

@pytest.mark.parametrize("bad", [b"{}", msg(0, kind="x"), msg(0, value="v" * 65), b'{"device":"d","run":"t","seq":1,"kind":"alert","ts":Infinity}', msg(2**60)])
def test_pydantic_rejects(bad):
    assert gateway.handle(gateway.connect(), bad, 1) == "malformed"

def test_stale_generation_not_acked_but_persisted():
    gateway.S.cl, gateway.S.gen = Cl(), 5
    assert gateway.process(M(msg(0)), gateway.connect(), gen=4) and gateway.S.cl.acks == [] and gateway.S.stale_acks == 1
    assert gateway.process(M(msg(1)), gateway.connect(), gen=5) and gateway.S.cl.acks == [1]

def test_dead_letter_after_retries_is_durable_and_frees_inflight(monkeypatch):
    gateway.S.cl, gateway.S.gen = Cl(), 1; monkeypatch.setattr(gateway, "handle", lambda *a: (_ for _ in ()).throw(RuntimeError("db down")))
    gateway.STOP.clear(); gateway.PQ.put((0.0, 1, M(msg(0), mid=9), 1)); t = threading.Thread(target=gateway.worker, daemon=True); t.start()
    for _ in range(60):
        if gateway.S.dead: break
        time.sleep(0.1)
    gateway.STOP.set(); t.join(3); assert gateway.S.dead == 1 and gateway.S.cl.acks == [9]
    r = gateway.connect().execute("SELECT kind, reason, payload FROM quarantine").fetchone(); assert (r[0], r[1].startswith("persist")) == ("dead", True) and json.loads(r[2])["seq"] == 0

def test_aging_prevents_telemetry_starvation(monkeypatch):
    monkeypatch.setattr(gateway, "ALERT_BONUS", 0.05)
    gateway.enqueue(M(b"", topic="riq/d/telemetry")); time.sleep(0.12)
    for _ in range(3): gateway.enqueue(M(b"", topic="riq/d/alert"))
    assert gateway.PQ.get()[2].topic.endswith("telemetry")      # old telemetry beats later alerts
    gateway.PQ.get(); gateway.enqueue(M(b"", topic="riq/d/telemetry")); gateway.enqueue(M(b"", topic="riq/d/alert"))
    assert gateway.PQ.get()[2].topic.endswith("alert")          # fresh alert still first

def test_recovery_waits_until_caught_up():
    evs = []; gateway.ev = lambda t, d="": evs.append(t); S = gateway.S
    S.recovering, S.state, S.since, S.recon_t, S.outage_t, S.last_msg = True, "connected", 5, time.time() - 2, time.time() - 5, time.time()
    S.last_delay = 4.0; gateway.recovery_check(0); assert S.recovering and not evs      # queue empty but still replaying old messages
    S.last_delay = 0.1; gateway.recovery_check(0); assert not S.recovering and evs == ["recovery_completed"]

def test_api_auth_validation_and_rate_limit(monkeypatch):
    from fastapi.testclient import TestClient
    monkeypatch.setattr(gateway, "API_TOKEN", "s3cret"); monkeypatch.setattr(gateway, "RATE_POSTS", 3); gateway.BUCKET.clear()
    with TestClient(gateway.app) as c:
        assert c.get("/api/health").status_code == 200 and c.get("/api/summary").status_code == 401
        h = {"X-API-Key": "s3cret"}; assert c.get("/api/summary", headers=h).status_code == 200
        assert c.post("/api/config", json={"proc_ms": -1}, headers=h).status_code == 422
        assert c.post("/api/sensors/start", json={"n": 999}, headers=h).status_code == 422
        assert c.get("/api/messages?kind=x", headers=h).status_code == 422 and c.get("/api/run/bad%20id", headers=h).status_code == 422
        codes = [c.post("/api/config", json={"proc_ms": 1}, headers=h).status_code for _ in range(4)]; assert codes[-1] == 429
    gateway.BUCKET.clear()

def test_sensor_retry_exhaustion_goes_to_dead_table_and_ids_dont_collide(tmp_path):
    s = sensors.Sensor("c", "a-b", 1, 1, outbox=str(tmp_path)); s2 = sensors.Sensor("b-c", "a", 1, 1, outbox=str(tmp_path))
    assert s.c._client_id != s2.c._client_id and s.db.execute("PRAGMA database_list").fetchone()[2] != s2.db.execute("PRAGMA database_list").fetchone()[2]
    s.publish("telemetry", 1); s.db.execute("UPDATE outbox SET tries=?", (sensors.MAX_TRIES,)); s.flush()
    assert s.pending() == 0 and s.dead == 1 and s.db.execute("SELECT COUNT(*) FROM dead").fetchone()[0] == 1
    with pytest.raises(ValueError): sensors.Sensor("bad.id", "r", 1, 1, outbox=str(tmp_path))

# ---- V3 regression tests
def test_topic_payload_mismatch_is_quarantined_not_stored():
    db = gateway.connect()
    assert gateway.handle(db, msg(0, dev="d"), 1, "riq/other/telemetry") == "malformed" and gateway.handle(db, msg(0, kind="alert"), 1, "riq/d/telemetry") == "malformed"
    assert gateway.handle(db, msg(0), 1, "riq/d/telemetry") == "stored"
    assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 1 and db.execute("SELECT COUNT(*) FROM quarantine WHERE reason='topic_payload_mismatch'").fetchone()[0] == 2

def test_malformed_quarantined_before_ack_and_ack_withheld_if_quarantine_fails(monkeypatch):
    gateway.S.cl, gateway.S.gen = Cl(), 1; db = gateway.connect(); seen = []
    gateway.S.cl.ack = lambda mid, q: seen.append(db.execute("SELECT COUNT(*) FROM quarantine").fetchone()[0])
    assert gateway.process(M(b"garbage"), db, gen=1) and seen == [1]
    monkeypatch.setattr(gateway, "quarantine", lambda *a: (_ for _ in ()).throw(sqlite3.OperationalError("database or disk is full")))
    gateway.S.cl = Cl(); assert gateway.process(M(b"garbage2"), db, gen=1) is False and gateway.S.cl.acks == []   # never acked => never silently dropped

def test_dead_letter_failure_retains_message_and_never_acks(monkeypatch):
    gateway.S.cl, gateway.S.gen = Cl(), 1
    monkeypatch.setattr(gateway, "handle", lambda *a: (_ for _ in ()).throw(RuntimeError("x"))); monkeypatch.setattr(gateway, "dead_letter", lambda *a: (_ for _ in ()).throw(OSError("read-only fs")))
    real_sleep = time.sleep; monkeypatch.setattr(gateway.time, "sleep", lambda s: real_sleep(0.001)); gateway.STOP.clear(); gateway.S.outstanding = 1
    gateway.PQ.put((0.0, 1, M(msg(0)), 1)); t = threading.Thread(target=gateway.worker, daemon=True); t.start()
    for _ in range(100):
        if gateway.S.dl_failures >= 2: break
        real_sleep(0.02)
    gateway.STOP.set(); t.join(3)
    assert gateway.S.dl_failures >= 2 and gateway.S.cl.acks == [] and gateway.S.dead == 0 and gateway.S.outstanding == 1   # still held, still counted

def test_recovery_blocked_while_work_outstanding():
    evs = []; gateway.ev = lambda t, d="": evs.append(t); S = gateway.S
    S.recovering, S.state, S.since, S.recon_t, S.outage_t, S.last_msg, S.last_delay = True, "connected", 3, time.time() - 1, time.time() - 4, time.time(), 0.1
    S.outstanding = 1; gateway.recovery_check(0); assert S.recovering and not evs
    S.outstanding = 0; gateway.recovery_check(0); assert not S.recovering and evs == ["recovery_completed"]

def test_database_lock_is_survived_without_ack_then_succeeds(tmp_path):
    db = gateway.connect(); db.execute("PRAGMA busy_timeout=100"); gateway.S.cl, gateway.S.gen = Cl(), 1
    locker = sqlite3.connect(gateway.DB_PATH); locker.execute("BEGIN IMMEDIATE")      # another writer holds the lock
    assert gateway.process(M(msg(0)), db, gen=1) is False and gateway.S.cl.acks == []
    locker.rollback(); locker.close(); assert gateway.process(M(msg(0)), db, gen=1) is True and gateway.S.cl.acks == [1]

def test_retention_backup_restore_and_integrity(tmp_path):
    db = gateway.connect()
    for i in range(5): gateway.handle(db, msg(i, ts=time.time()), 1)
    gateway.handle(db, msg(99, ts=time.time() - 40 * 86400), 1)
    db.execute("UPDATE messages SET stored_ts=? WHERE seq=99", (time.time() - 40 * 86400,)); db.execute("UPDATE arrivals SET recv_ts=? WHERE msg_id LIKE '%|99'", (time.time() - 40 * 86400,)); db.commit()
    assert gateway.purge(days=30)["messages"] == 1 and db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 5
    dest = str(tmp_path / "bk.db"); assert gateway.backup(dest) == dest and gateway.integrity(dest) == "ok"
    db.execute("DELETE FROM messages"); db.commit(); gateway.restore(dest); assert gateway.connect().execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 5
    open(tmp_path / "bad.db", "wb").write(b"not a database" * 100)
    with pytest.raises(Exception): gateway.restore(str(tmp_path / "bad.db"))

def test_schema_version_and_newer_schema_refused(tmp_path):
    c = gateway.connect(); gateway.migrate(c); assert c.execute("PRAGMA user_version").fetchone()[0] == gateway.SCHEMA_VERSION
    c.execute("PRAGMA user_version=99"); 
    with pytest.raises(RuntimeError): gateway.migrate(c)

def test_production_fails_closed_without_secrets(monkeypatch):
    monkeypatch.setattr(gateway, "ENV_MODE", "production"); monkeypatch.setattr(gateway, "API_TOKEN", "short")
    with pytest.raises(RuntimeError, match="RIQ_API_TOKEN"): gateway.check_config()
    monkeypatch.setattr(gateway, "API_TOKEN", "x" * 20); monkeypatch.setattr(gateway, "MQTT_USER", "u"); monkeypatch.setattr(gateway, "MQTT_PASS", "p"); gateway.check_config()

def test_request_size_limit_health_and_ready_semantics():
    from fastapi.testclient import TestClient
    with TestClient(gateway.app) as c:
        assert c.post("/api/config", content=b"x" * 70000, headers={"content-type": "application/json"}).status_code == 413
        assert c.get("/api/health").status_code == 200                      # liveness ok (workers alive)
        r = c.get("/api/ready"); assert r.status_code == 503 and r.json()["broker"] != "connected"   # broker unreachable -> not ready

def test_sensor_stop_reports_outcome_and_never_kills_draining_sensor(monkeypatch):
    import subprocess
    class P:
        killed = False
        def poll(s): return None
        def terminate(s): pass
        def wait(s, t=None): raise subprocess.TimeoutExpired("x", t)
        def kill(s): P.killed = True
    gateway.S.sensors = P(); monkeypatch.setattr(gateway, "SENSOR_DRAIN", 0.01)
    r = gateway.stop_sensors(); assert r["stopped"] is False and P.killed is False

def test_sensor_env_strips_api_token_and_gateway_credentials_keeps_secret(monkeypatch):
    for k, v in dict(RIQ_API_TOKEN="t", MQTT_USER="gw", MQTT_PASS="gp", MQTT_SENSOR_SECRET="sec").items(): monkeypatch.setenv(k, v)
    e = gateway.sensor_env(); assert not {"RIQ_API_TOKEN", "MQTT_USER", "MQTT_PASS"} & set(e) and e["MQTT_SENSOR_SECRET"] == "sec"

def test_qos0_never_counted_as_acknowledged(tmp_path):
    s = sensors.Sensor("q", "r", 0, 1, outbox=str(tmp_path)); s.connected = True
    class I: rc = 0; mid = 1
    s.c.publish = lambda *a, **k: I(); s.publish("telemetry", 1); s.on_publish(None, None, 1, 0, None)
    assert s.pending() == 0 and s.acked == 0 and s.handed_off == 1

# ---- final remediation tests
def test_sqlite_synchronous_full_by_default():
    assert gateway.connect().execute("PRAGMA synchronous").fetchone()[0] == 2   # 2 == FULL

def test_body_limit_enforced_without_content_length():
    from fastapi.testclient import TestClient
    def gen(): yield b"x" * 40000; yield b"x" * 40000          # chunked: no Content-Length header
    with TestClient(gateway.app) as c:
        assert c.post("/api/config", content=gen(), headers={"content-type": "application/json"}).status_code == 413
        assert c.post("/api/config", json={"proc_ms": 1}).status_code == 200

def test_retry_is_delayed_not_blocking_other_messages(monkeypatch):
    gateway.S.cl, gateway.S.gen = Cl(), 1; monkeypatch.setattr(gateway, "RETRY_BASE", 1.0); real = gateway.handle
    monkeypatch.setattr(gateway, "handle", lambda db, p, q, tp=None: (_ for _ in ()).throw(RuntimeError("transient")) if b'"seq": 0' in p else real(db, p, q, tp))
    gateway.STOP.clear(); gateway.enqueue(M(msg(0))); gateway.enqueue(M(msg(1))); t = threading.Thread(target=gateway.worker, daemon=True); t.start(); t0 = time.time()
    while time.time() - t0 < 3 and not gateway.rows("SELECT 1 FROM messages WHERE seq=1"): time.sleep(0.01)
    took = time.time() - t0; gateway.STOP.set(); t.join(3)
    assert took < 0.6 and not gateway.rows("SELECT 1 FROM messages WHERE seq=0") and gateway.S.outstanding == 1   # seq1 done while seq0 waits for its retry slot

def test_run_metrics_report_processing_window():
    db = gateway.connect()
    for i in range(3): gateway.handle(db, msg(i), 1); time.sleep(0.01)
    m = gateway.run_metrics("t"); assert m["first_stored"] < m["last_stored"] and m["unique"] == 3

def test_sensor_uses_per_device_credentials(tmp_path, monkeypatch):
    import hashlib; monkeypatch.setattr(sensors, "SENSOR_SECRET", "topsecret")
    a, b = sensors.Sensor("s1", "r", 1, 1, outbox=str(tmp_path)), sensors.Sensor("s2", "r", 1, 1, outbox=str(tmp_path))
    assert a.c._username == b"s1" and a.c._password != b.c._password and a.c._password == hashlib.sha256(b"topsecret:s1").hexdigest()[:32].encode()

def test_recovery_completes_when_backlog_drained_and_traffic_stopped():
    evs = []; gateway.ev = lambda t, d="": evs.append((t, d)); S = gateway.S
    S.recovering, S.state, S.since, S.recon_t, S.outage_t, S.last_delay, S.outstanding = True, "connected", 4, time.time() - 9, time.time() - 12, 6.0, 0
    S.last_msg = time.time(); gateway.recovery_check(0); assert S.recovering          # newest message still late and still recent -> not yet
    S.last_msg = time.time() - 3; gateway.recovery_check(0); assert not S.recovering and json.loads(evs[-1][1])["backlog"] == 4

def test_recovery_with_empty_backlog_completes_after_idle_window():
    evs = []; gateway.ev = lambda t, d="": evs.append((t, d)); S = gateway.S
    S.recovering, S.state, S.since, S.outstanding, S.outage_t = True, "connected", 0, 0, time.time() - 20
    S.recon_t = time.time() - 3; gateway.recovery_check(0); assert S.recovering      # too early to conclude "no backlog"
    S.recon_t = time.time() - 11; gateway.recovery_check(0); assert not S.recovering and json.loads(evs[-1][1])["backlog"] == 0
