import json, shutil, subprocess, time, pytest
import paho.mqtt.client as mqtt
import sensors

def mk(tmp_path, **kw): return sensors.Sensor("s1", "r1", 1, 0.1, outbox=str(tmp_path), **kw)

def test_messages_stay_pending_while_disconnected_and_survive_restart(tmp_path):
    s = mk(tmp_path)
    for i in range(5): s.publish("telemetry", i)                  # never connected: must be buffered, not dropped
    assert s.pending() == 0 + 5 and s.attempted == 0
    s2 = mk(tmp_path)                                              # "process restart": same outbox file
    assert s2.pending() == 5 and s2.seq == 5                       # nothing lost, sequence continues (no reuse)

@pytest.mark.skipif(not shutil.which("mosquitto"), reason="mosquitto not installed")
def test_sensor_buffers_during_broker_outage_then_delivers_everything(tmp_path):
    port = 18830; (tmp_path / "m.conf").write_text(f"listener {port}\nallow_anonymous true\n"); got = set()
    s = mk(tmp_path, duration=0.8, port=port); s.c.reconnect_delay_set(3, 3); s.start(); time.sleep(1.3)
    assert s.pending() >= 8 and s.acked == 0                       # broker down: all buffered, none acked
    broker = subprocess.Popen(["mosquitto", "-c", str(tmp_path / "m.conf")], stderr=subprocess.DEVNULL)
    sub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    try:
        time.sleep(0.5); sub.on_message = lambda c, u, m: got.add(json.loads(m.payload)["seq"])
        sub.connect("localhost", port); sub.subscribe("riq/#", 1); sub.loop_start(); s.join(60); time.sleep(0.5)
        assert s.pending() == 0 and got == set(range(s.seq)) and s.acked >= s.seq   # replay after reconnect, in full, gap-free
    finally: sub.loop_stop(); broker.terminate()
