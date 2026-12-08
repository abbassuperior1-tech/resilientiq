"""Simulated IoT sensors with a persistent SQLite outbox.
Delivery states: GENERATED (row in outbox, seq assigned) -> SENT (publish() accepted while connected) -> ACKED (paho on_publish:
PUBACK for QoS1, PUBCOMP for QoS2; for QoS0 only 'handed to the socket'). A row is deleted ONLY when ACKED. Unacked rows are re-sent after
ACK_TIMEOUT (max MAX_TRIES) and after every reconnect; duplicates caused by lost acks are removed by the gateway (run-device-seq key)."""
import argparse, collections, hashlib, json, os, random, re, signal, sqlite3, threading, time
import paho.mqtt.client as mqtt

HOST, PORT = os.getenv("MQTT_HOST", "localhost"), int(os.getenv("MQTT_PORT", "1883"))
OUTBOX = os.getenv("RIQ_OUTBOX", "outbox"); ACK_TIMEOUT, MAX_TRIES = 10, 20
MQTT_USER, MQTT_PASS, MQTT_TLS_CA = os.getenv("MQTT_USER", ""), os.getenv("MQTT_PASS", ""), os.getenv("MQTT_TLS_CA", "")
SENSOR_SECRET = os.getenv("MQTT_SENSOR_SECRET", "")
def device_credentials(dev, secret): return dev, hashlib.sha256(f"{secret}:{dev}".encode()).hexdigest()[:32]   # per-device login; broker ACL pins topics to username
IDP = re.compile(r"^[A-Za-z0-9_-]{1,40}$"); ACTIVE = []

class Sensor(threading.Thread):
    def __init__(self, dev, run, qos, interval, alert_every=0, duration=0, host=HOST, port=PORT, outbox=OUTBOX):
        super().__init__(daemon=True)
        if not (IDP.match(dev) and IDP.match(run)): raise ValueError("invalid device/run id")
        self.dev, self.run_id, self.qos, self.interval, self.alert_every, self.duration = dev, run, qos, interval, alert_every, duration
        self.host, self.port, self.mult, self.attempted, self.acked, self.handed_off = host, port, 1, 0, 0, 0   # QoS0 'handed_off' = written to socket only, NOT broker-confirmed
        self.trig, self.stop_ev, self.lock = threading.Event(), threading.Event(), threading.RLock()
        self.mids, self.sent_at, self.connected = {}, {}, False
        self.acks, self.epoch, self.seen = collections.deque(), 0, 0   # callbacks only touch these lock-free; the sensor thread does all DB work
        os.makedirs(outbox, exist_ok=True)
        self.db = sqlite3.connect(os.path.join(outbox, f"{run}.{dev}.db"), check_same_thread=False)
        self.db.execute("CREATE TABLE IF NOT EXISTS outbox(seq INTEGER PRIMARY KEY, topic TEXT, payload TEXT, qos INT, tries INT DEFAULT 0)")
        self.db.execute("CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v INT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS dead(seq INTEGER PRIMARY KEY, topic TEXT, payload TEXT, qos INT, tries INT, ts REAL)")   # retry-exhausted messages
        self.db.execute("PRAGMA journal_mode=WAL"); self.dead = self.db.execute("SELECT COUNT(*) FROM dead").fetchone()[0]
        r = self.db.execute("SELECT v FROM meta WHERE k='seq'").fetchone(); self.seq = r[0] if r else 0   # survives restarts
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"{run}:{dev}")   # ':' cannot occur in ids => unique client ids
        if SENSOR_SECRET: c.username_pw_set(*device_credentials(dev, SENSOR_SECRET))
        elif MQTT_USER: c.username_pw_set(MQTT_USER, MQTT_PASS)
        if MQTT_TLS_CA: c.tls_set(ca_certs=MQTT_TLS_CA)
        c.reconnect_delay_set(1, 8); c.max_inflight_messages_set(200)
        c.on_connect, c.on_disconnect, c.on_publish, c.on_message = self.on_connect, self.on_disconnect, self.on_publish, self.on_ctl
        self.c = c

    def on_connect(self, c, u, f, rc, p):
        if rc != 0: return
        c.subscribe([("riq/control/rate", 1), ("riq/control/trigger", 1)])
        self.connected = True; self.epoch += 1            # the sensor loop replays pending rows in seq order on its next flush()

    def on_disconnect(self, c, u, f, rc, p):
        self.connected = False; self.epoch += 1

    def on_publish(self, c, u, mid, rc, p): self.acks.append(mid)   # no lock here: paho may hold its own mutex while calling us

    def _reap(self):   # lock held: turn broker acks into outbox deletions
        if self.seen != self.epoch: self.mids.clear(); self.sent_at.clear(); self.acks.clear(); self.seen = self.epoch   # new connection
        while self.acks:
            e = self.mids.pop(self.acks.popleft(), None)
            if e is not None:
                seq, q = e
                if self.db.execute("DELETE FROM outbox WHERE seq=?", (seq,)).rowcount:
                    if q > 0: self.acked += 1
                    else: self.handed_off += 1
                self.sent_at.pop(seq, None)
        self.db.commit()

    def on_ctl(self, c, u, msg):
        if msg.topic.endswith("rate"): self.mult = max(1, int(msg.payload or 1))   # bandwidth-aware reporting
        else: self.trig.set()                                                    # dashboard-triggered urgent alert

    def flush(self):
        with self.lock:
            self._reap()
            if self.db.execute("SELECT COUNT(*) FROM outbox WHERE tries>=?", (MAX_TRIES,)).fetchone()[0]:   # retry exhaustion -> dead table (counted, never silent)
                self.db.execute("INSERT OR IGNORE INTO dead SELECT seq,topic,payload,qos,tries,? FROM outbox WHERE tries>=?", (time.time(), MAX_TRIES))
                self.dead += self.db.execute("DELETE FROM outbox WHERE tries>=?", (MAX_TRIES,)).rowcount; self.db.commit()
            if not self.connected: return
            now = time.time()
            for seq, topic, payload, qos in self.db.execute("SELECT seq,topic,payload,qos FROM outbox WHERE tries<? ORDER BY seq", (MAX_TRIES,)).fetchall():
                if now - self.sent_at.get(seq, 0) < ACK_TIMEOUT: continue      # still in flight
                info = self.c.publish(topic, payload, qos)
                if info.rc == 0:
                    self.mids[info.mid] = (seq, qos); self.sent_at[seq] = now; self.attempted += 1
                    self.db.execute("UPDATE outbox SET tries=tries+1 WHERE seq=?", (seq,))
            self.db.commit()

    def pending(self):
        with self.lock: self._reap(); return self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]

    def publish(self, kind, value):
        with self.lock:   # identity + seq are fixed and persisted BEFORE any delivery attempt
            m = dict(device=self.dev, run=self.run_id, seq=self.seq, kind=kind, value=value, ts=time.time())
            self.db.execute("INSERT INTO outbox(seq,topic,payload,qos) VALUES(?,?,?,?)", (self.seq, f"riq/{self.dev}/{kind}", json.dumps(m), self.qos if kind == "telemetry" else max(self.qos, 1)))
            self.seq += 1; self.db.execute("INSERT OR REPLACE INTO meta VALUES('seq',?)", (self.seq,)); self.db.commit()
        self.flush()

    def run(self):
        self.c.connect_async(self.host, self.port); self.c.loop_start()
        t0, temp = time.time(), 22 + random.random() * 4
        while not self.stop_ev.is_set() and (not self.duration or time.time() - t0 < self.duration):
            temp += random.uniform(-0.3, 0.3); self.publish("telemetry", round(temp, 2))
            if self.alert_every and self.seq % self.alert_every == 0: self.publish("alert", "high-temp")
            if self.trig.wait(self.interval * self.mult): self.trig.clear(); self.publish("alert", "manual-trigger")
            self.flush()                                                         # retry unacked messages after timeout
        for _ in range(60 if self.duration else 20):                               # drain outbox before exiting
            if self.pending() == 0: break
            time.sleep(0.5); self.flush()
        self.c.loop_stop(); self.c.disconnect()

def run_sensors(run, n=4, qos=1, interval=0.1, duration=10, alert_every=0, **kw):
    ss = [Sensor(f"s{i+1}", run, qos, interval, alert_every, duration, **kw) for i in range(n)]
    ACTIVE[:] = ss; [s.start() for s in ss]; [s.join() for s in ss]
    return dict(handed_off=sum(s.handed_off for s in ss), dead=sum(s.dead for s in ss), generated=sum(s.seq for s in ss), attempted=sum(s.attempted for s in ss), acked=sum(s.acked for s in ss), pending=sum(s.pending() for s in ss))

if __name__ == "__main__":
    a = argparse.ArgumentParser(); a.add_argument("--n", type=int, default=4); a.add_argument("--qos", type=int, default=1)
    a.add_argument("--interval", type=float, default=1.0); a.add_argument("--run", default=f"live-{int(time.time())}")
    signal.signal(signal.SIGTERM, lambda *_: [s.stop_ev.set() for s in ACTIVE])   # graceful stop: drain outbox, then exit
    a = a.parse_args(); print(f"{a.n} sensors, QoS {a.qos}, run={a.run}", flush=True); print(json.dumps(dict(shutdown=run_sensors(a.run, a.n, a.qos, a.interval, duration=0))), flush=True)   # final outcome incl. pending/dead
