"""REAL Mosquitto integration tests (no mocks of the broker or of paho)."""
import json, os, pathlib, shutil, tempfile, socket, subprocess, threading, time, pytest
import paho.mqtt.client as mqtt
import gateway

pytestmark = pytest.mark.skipif(not shutil.which("mosquitto"), reason="mosquitto not installed")
PORT = 18831

class Broker:
    def __init__(s, tmp, repo=False):
        s.conf = tmp / "m.conf"; s.p = None
        s.dir = pathlib.Path(tempfile.mkdtemp(prefix="riqit-")); os.chmod(s.dir, 0o755)   # persistence dir must be writable by the (privilege-dropped) mosquitto user
        if os.geteuid() == 0: shutil.chown(s.dir, "mosquitto", "mosquitto")
        if repo:   # the project's own mosquitto.conf (autosave etc.), only port / location / bind overridden
            t = (pathlib.Path(__file__).parent / "mosquitto.conf").read_text().replace("listener 1883", f"listener {PORT} 127.0.0.1").replace("/tmp/mosq/", f"{s.dir}/"); s.conf.write_text(t)
        else: s.conf.write_text(f"listener {PORT} 127.0.0.1\nallow_anonymous true\npersistence true\npersistence_location {s.dir}/\nmax_queued_messages 10000\n")
    def start(s):
        s.p = subprocess.Popen(["mosquitto", "-c", str(s.conf)], stderr=subprocess.DEVNULL)
        for _ in range(100):
            try: socket.create_connection(("127.0.0.1", PORT), 0.2).close(); return
            except OSError: time.sleep(0.05)
        raise RuntimeError("broker did not start")
    def stop(s): s.p.terminate(); s.p.wait(10)
    def crash(s): s.p.kill(); s.p.wait(10)

def until(fn, t=20):
    end = time.time() + t
    while time.time() < end:
        if fn(): return True
        time.sleep(0.05)
    return False

def publish(topic, seq, qos, dev):
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"pub-{time.time_ns()}"); c.connect("127.0.0.1", PORT); c.loop_start()
    c.publish(topic, json.dumps(dict(device=dev, run="it", seq=seq, kind="telemetry", value=1, ts=time.time())), qos=qos).wait_for_publish(10); c.loop_stop(); c.disconnect()

def stored(dev=None):
    return {r["device"] for r in gateway.rows("SELECT DISTINCT device FROM messages")} if dev is None else gateway.rows("SELECT seq FROM messages WHERE device=?", (dev,))

def _up(tmp_path, monkeypatch, repo):
    monkeypatch.setattr(gateway, "DB_PATH", str(tmp_path / "i.db")); monkeypatch.setattr(gateway, "HOST", "127.0.0.1"); monkeypatch.setattr(gateway, "PORT", PORT)
    c = gateway.connect(); gateway.migrate(c); c.close()
    S = gateway.S; S.cl, S.state, S.gen, S.outstanding, S.stored, S.since, S.stale_acks, S.lost_t, S.recovering = None, "starting", 0, 0, 0, 0, 0, None, False
    while not gateway.PQ.empty(): gateway.PQ.get()
    b = Broker(tmp_path, repo); b.start(); gateway.STOP.clear(); gateway.start_client()
    w = threading.Thread(target=gateway.worker, daemon=True); w.start()
    assert until(lambda: S.state == "connected"); time.sleep(0.5)   # let SUBSCRIBE reach the broker before any publisher races it
    return b, w

def _down(b, w):
    gateway.STOP.set(); w.join(5)
    try: gateway.S.cl.disconnect(); gateway.S.cl.loop_stop()
    except Exception: pass
    if b.p.poll() is None: b.stop()
    shutil.rmtree(b.dir, ignore_errors=True)

@pytest.fixture
def env(tmp_path, monkeypatch):
    b, w = _up(tmp_path, monkeypatch, False); yield b; _down(b, w)

@pytest.fixture
def env_repo(tmp_path, monkeypatch):
    b, w = _up(tmp_path, monkeypatch, True); yield b; _down(b, w)

def test_real_broker_restart_automatic_reconnect_new_generation_no_loss(env):
    S = gateway.S; publish("riq/a/telemetry", 0, 1, "a"); assert until(lambda: len(stored("a")) == 1)
    g0 = S.gen; env.stop(); assert until(lambda: S.state == "reconnecting") and S.gen > g0      # automatic reconnect path bumps the connection generation
    g1 = S.gen; env.start(); assert until(lambda: S.state == "connected") and S.gen > g1          # new CONNACK => new generation again
    publish("riq/a/telemetry", 1, 1, "a"); assert until(lambda: len(stored("a")) == 2) and until(lambda: S.outstanding == 0)

def test_real_broker_qos_semantics_across_gateway_outage(env):
    S = gateway.S; S.state, S.lost_t = "disconnected", time.time(); S.cl.disconnect(); S.cl.loop_stop()    # persistent session now offline
    for q in (0, 1, 2): publish(f"riq/q{q}/telemetry", 0, q, f"q{q}")
    gateway.start_client(); assert until(lambda: S.state == "connected")
    assert until(lambda: {"q1", "q2"} <= stored(), 15); time.sleep(1.0)
    assert stored() == {"q1", "q2"}          # observed: QoS1/2 queued by the broker and delivered after reconnect; QoS0 NOT delivered (at-most-once)
    assert gateway.rows("SELECT COUNT(*) n FROM messages")[0]["n"] == 2

def test_real_broker_duplicate_delivery_is_idempotent_and_counted(env):
    for _ in range(3): publish("riq/d/telemetry", 7, 1, "d")                 # same logical message delivered 3 times
    assert until(lambda: gateway.rows("SELECT COUNT(*) n FROM arrivals")[0]["n"] == 3)
    assert gateway.rows("SELECT COUNT(*) n FROM messages")[0]["n"] == 1 and gateway.run_metrics("it")["duplicates"] == 2

def test_real_broker_topic_mismatch_quarantined_and_acked(env):
    publish("riq/evil/telemetry", 0, 1, "victim")                            # publisher spoofs another device in payload
    assert until(lambda: gateway.rows("SELECT COUNT(*) n FROM quarantine")[0]["n"] == 1)
    assert gateway.rows("SELECT COUNT(*) n FROM messages")[0]["n"] == 0 and until(lambda: gateway.S.outstanding == 0)

def _outage_with_queued_messages(b, restart):
    S = gateway.S; S.state, S.lost_t = "disconnected", time.time(); S.cl.disconnect(); S.cl.loop_stop()      # gateway offline, persistent session kept by broker
    for seq in range(3):
        publish(f"riq/q1/telemetry", seq, 1, "q1"); publish(f"riq/q2/telemetry", seq, 2, "q2")
    publish("riq/q0/telemetry", 0, 0, "q0")                                                              # QoS 0: never queued
    restart(b)                                                                                           # broker restarts while the gateway is still down
    gateway.start_client(); assert until(lambda: S.state == "connected")
    assert until(lambda: gateway.rows("SELECT COUNT(*) n FROM messages")[0]["n"] >= 6, 25); assert until(lambda: S.outstanding == 0); time.sleep(1.5)
    m = gateway.rows("SELECT device, seq FROM messages ORDER BY device, seq"); a = gateway.rows("SELECT msg_id, COUNT(*) n, SUM(dup) d FROM arrivals GROUP BY msg_id")
    assert (b.dir / "mosquitto.db").exists()   # persistence file really written by the broker
    assert [(r["device"], r["seq"]) for r in m] == [("q1", 0), ("q1", 1), ("q1", 2), ("q2", 0), ("q2", 1), ("q2", 2)]   # stored exactly once, QoS0 absent
    assert len(a) == 6 and all(r["n"] == 1 and (r["d"] or 0) == 0 for r in a)                                          # each delivered exactly once: no duplicate arrivals
    assert gateway.rows("SELECT COUNT(*) n FROM quarantine")[0]["n"] == 0

def test_graceful_broker_restart_while_gateway_down_queued_qos1_qos2_persisted_exactly_once(env_repo):
    def restart(b): b.stop(); b.start()
    _outage_with_queued_messages(env_repo, restart)

def test_crash_broker_restart_while_gateway_down_recovers_after_autosave_window(env_repo):
    assert "autosave_interval" in (pathlib.Path(__file__).parent / "mosquitto.conf").read_text()
    def restart(b): time.sleep(6.5); b.crash(); b.start()                                              # autosave_interval is 5 s: wait it out, then kill -9
    _outage_with_queued_messages(env_repo, restart)
