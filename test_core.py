import json, time, pytest
import gateway

@pytest.fixture(autouse=True)
def fresh_state():
    S = gateway.S; S.cl, S.state, S.adapt, S.mult, S.last_adapt, S.priority, S.proc_ms = None, "starting", False, 1, 0, True, 0
    yield

@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(gateway, "DB_PATH", str(tmp_path / "t.db")); c = gateway.connect(); c.executescript(gateway.SCHEMA); c.commit()
    monkeypatch.setattr(gateway, "ev", lambda *a, **k: None); return c

def msg(seq, kind="telemetry", ts=None, run="t", dev="d", value=1):
    return json.dumps(dict(device=dev, run=run, seq=seq, kind=kind, value=value, ts=time.time() if ts is None else ts)).encode()

class FakeMsg:
    def __init__(s, payload, qos=1, topic="riq/d/telemetry"): s.payload, s.qos, s.topic, s.mid = payload, qos, topic, 7

def test_valid_message_persisted_and_duplicate_not_second_record(db):
    assert gateway.handle(db, msg(0), 1) == "stored" and gateway.handle(db, msg(0), 1) == "duplicate"
    assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 1
    assert db.execute("SELECT COUNT(*), SUM(dup) FROM arrivals").fetchone()[:] == (2, 1)

@pytest.mark.parametrize("bad", [b"not json", msg(-1), msg(0, dev="a b"), msg(0, run="x/y"), msg(0, value="x" * 100), msg(0, kind="evil"),
                                 b'{"device":"d","run":"t","seq":0,"kind":"telemetry","ts":NaN}'])
def test_malformed_rejected_and_not_stored(db, bad):
    assert gateway.handle(db, bad, 1) == "malformed" and db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 0

def test_gap_counts_leading_and_middle_losses(db):
    for s in (2, 4): gateway.handle(db, msg(s), 1)           # 0,1,3 missing; trailing loss is invisible by design
    assert gateway.run_metrics("t")["gaps"] == 3

def test_delayed_classification_and_per_run_isolation(db):
    gateway.handle(db, msg(0, ts=time.time() - 10), 1); gateway.handle(db, msg(0, run="other"), 1)
    a, b = gateway.run_metrics("t"), gateway.run_metrics("other")
    assert (a["unique"], a["delayed"], b["unique"], b["delayed"]) == (1, 1, 1, 0)

def test_ack_only_after_durable_commit(db):
    seen = []
    class Cl:
        def ack(self, mid, qos): seen.append(gateway.connect().execute("SELECT COUNT(*) FROM messages").fetchone()[0])
    gateway.S.cl = Cl(); assert gateway.process(FakeMsg(msg(0)), db) and seen == [1]

def test_worker_survives_processing_error_and_does_not_ack(db, monkeypatch):
    acks = []; gateway.S.cl = type("C", (), {"ack": lambda s, m, q: acks.append(m)})()
    real = gateway.handle; monkeypatch.setattr(gateway, "handle", lambda *a: (_ for _ in ()).throw(RuntimeError("disk full")))
    assert gateway.process(FakeMsg(msg(0)), db) is False and acks == []
    monkeypatch.setattr(gateway, "handle", real); assert gateway.process(FakeMsg(msg(0)), db) is True and acks == [7]

def test_alert_priority_served_before_queued_telemetry():
    while not gateway.PQ.empty(): gateway.PQ.get()
    gateway.S.priority = True
    for i in range(5): gateway.enqueue(FakeMsg(b"", topic="riq/d/telemetry"))
    gateway.enqueue(FakeMsg(b"", topic="riq/d/alert")); assert gateway.PQ.get()[2].topic.endswith("/alert")
    while not gateway.PQ.empty(): gateway.PQ.get()

def test_adaptive_reporting_raises_then_gradually_restores(db):
    pub = []; gateway.S.cl = type("C", (), {"publish": lambda s, t, p, **k: pub.append((t, p, k.get("retain")))})()
    gateway.S.state, gateway.S.adapt, gateway.S.mult, gateway.S.last_adapt = "connected", True, 1, 0
    t = time.time() + 10; gateway.adapt_step(gateway.S.hi + 5, t); assert gateway.S.mult == 2
    gateway.adapt_step(gateway.S.hi + 5, t + 1); assert gateway.S.mult == 2            # hold-off prevents oscillation
    gateway.adapt_step(0, t + 5); assert gateway.S.mult == 1 and pub[-1] == ("riq/control/rate", "1", True)

def test_data_survives_restart(db, tmp_path):
    gateway.handle(db, msg(0), 1); db.close(); assert gateway.connect().execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 1

def test_api_responses(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    monkeypatch.setattr(gateway, "DB_PATH", str(tmp_path / "api.db")); monkeypatch.setattr(gateway, "PORT", 1)   # no broker: independent of local services
    with TestClient(gateway.app) as c:
        assert c.get("/api/health").json()["app"] == "ok"
        assert {"unique", "gaps", "queue_depth", "devices"} <= set(c.get("/api/summary").json())
        assert c.get("/api/run/none").json()["unique"] == 0                             # empty dataset, no crash
        assert c.post("/api/gateway/disconnect").status_code == 409                    # not connected -> meaningful error
