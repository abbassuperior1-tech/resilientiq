"""REAL Mosquitto: runs docker/mosquitto-entrypoint.sh (outside a container) with the production conf/ACL/TLS files."""
import json, os, pathlib, shutil, socket, subprocess, tempfile, time, pytest
import paho.mqtt.client as mqtt
from sensors import device_credentials

R = pathlib.Path(__file__).parent
need = [shutil.which(x) for x in ("mosquitto", "mosquitto_passwd", "mosquitto_sub", "openssl")]
pytestmark = pytest.mark.skipif(not all(need), reason="needs mosquitto, mosquitto_passwd, mosquitto_sub, openssl")
GW, HEALTH, SECRET, IDS = "gwpw-" + "a" * 8, "hpw-" + "b" * 8, "sensorsecret-" + "c" * 8, "s1 s2"

@pytest.fixture
def pub_tmp():   # world-traversable dir: mosquitto drops privileges to user 'mosquitto' when started as root (pytest's tmp_path is 0700)
    d = pathlib.Path(tempfile.mkdtemp(prefix="riqmq-")); os.chmod(d, 0o755); yield d; shutil.rmtree(d, ignore_errors=True)

def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p

def start(tmp, conf_name, plain_port, tls=False):
    root = tmp / "mq"; (root / "config").mkdir(parents=True); (root / "data").mkdir()
    txt = (R / conf_name).read_text().replace("/mosquitto", str(root)).replace("listener 1883", f"listener {plain_port} 127.0.0.1").replace("listener 8883", f"listener {plain_port} 127.0.0.1")
    (root / "config" / "mosquitto.conf").write_text(txt); shutil.copy(R / "mosquitto.acl", root / "config" / "acl")
    if tls:
        subprocess.run([str(R / "gen_certs.sh")], cwd=tmp, check=True, capture_output=True); shutil.copytree(tmp / "certs", root / "certs-src")
    if os.geteuid() == 0:
        for p in [root / "config", root / "config" / "mosquitto.conf", root / "config" / "acl", root / "data"]: shutil.chown(p, "mosquitto", "mosquitto") if p.exists() else None
    env = dict(os.environ, RIQ_MQ_ROOT=str(root), GW_PASS=GW, HEALTH_PASS=HEALTH, SN_SECRET=SECRET, SENSOR_IDS=IDS)
    p = subprocess.Popen(["sh", str(R / "docker" / "mosquitto-entrypoint.sh")], env=env, stderr=subprocess.PIPE)
    for _ in range(100):
        try: socket.create_connection(("127.0.0.1", plain_port), 0.2).close(); return p, root
        except OSError: time.sleep(0.05)
    p.kill(); raise RuntimeError(p.stderr.read().decode()[-700:])

def client(user, pw, port, tls_ca=None):
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"{user}-{time.time_ns()}"); c.username_pw_set(user, pw)
    if tls_ca: c.tls_set(ca_certs=tls_ca)
    return c

def health_rc(port, user, pw, extra=()):
    return subprocess.run(["mosquitto_sub", "-h", "localhost", "-p", str(port), *extra, "-u", user, "-P", pw, "-t", "$SYS/broker/uptime", "-C", "1", "-W", "8"], capture_output=True).returncode

def test_acl_health_user_and_per_device_topic_pinning(pub_tmp):
    port = free_port(); p, _ = start(pub_tmp, "mosquitto.docker.conf", port)
    try:
        assert health_rc(port, "riq-health", HEALTH) == 0                       # healthcheck identity works
        assert health_rc(port, "riq-gateway", GW) != 0                         # gateway user is NOT allowed to read $SYS (why the old healthcheck failed)
        got = []; g = client("riq-gateway", GW, port); g.on_message = lambda c, u, m: got.append(m.topic); g.connect("127.0.0.1", port); g.loop_start()
        g.subscribe([("riq/+/telemetry", 1), ("riq/+/alert", 1), ("riq/control/#", 1)]); time.sleep(0.5)
        s1 = client("s1", device_credentials("s1", SECRET)[1], port); s1.connect("127.0.0.1", port); s1.loop_start(); time.sleep(0.3)
        for t in ("riq/s1/telemetry", "riq/s2/telemetry", "riq/control/rate", "riq/s1/alert"): s1.publish(t, "{}", qos=1).wait_for_publish(5)
        time.sleep(1); assert sorted(got) == ["riq/s1/alert", "riq/s1/telemetry"]   # spoofing another device / control topic is dropped by the broker
        bad = client("s1", "wrong", port); rc = []; bad.on_connect = lambda c, u, f, r, p: rc.append(r.value if hasattr(r, "value") else r); bad.connect("127.0.0.1", port); bad.loop_start(); time.sleep(1)
        assert rc and rc[0] != 0                                                # bad password refused
        s1.loop_stop(); g.loop_stop(); bad.loop_stop()
    finally: p.terminate(); p.wait(10)

def test_tls_listener_private_key_mode_health_and_plaintext_refused(pub_tmp):
    port = free_port(); p, root = start(pub_tmp, "mosquitto.tls.conf", port, tls=True)
    try:
        key = root / "data" / "tls" / "server.key"; assert oct(key.stat().st_mode & 0o777) == "0o600"    # key protected by entrypoint
        ca = str(root / "data" / "tls" / "ca.crt")
        assert health_rc(port, "riq-health", HEALTH, ("--cafile", ca)) == 0     # same command as the TLS compose healthcheck
        ok = []; c = client("riq-gateway", GW, port, ca); c.on_connect = lambda cl, u, f, r, pr: ok.append(r == 0); c.connect("localhost", port); c.loop_start(); time.sleep(1); c.loop_stop()
        assert ok == [True]
        plain = client("riq-gateway", GW, port); res = []; plain.on_connect = lambda cl, u, f, r, pr: res.append(r)
        try: plain.connect("localhost", port); plain.loop_start(); time.sleep(1.5); plain.loop_stop()
        except Exception: pass
        assert not res or res[0] != 0                                           # plaintext client cannot use the TLS listener
    finally: p.terminate(); p.wait(10)
