"""STATIC deployment-config checks only. These do NOT prove the containers build or run (Docker was unavailable)."""
import pathlib, pytest
yaml = pytest.importorskip("yaml"); R = pathlib.Path(__file__).parent

def test_compose_hardening_and_least_privilege():
    c = yaml.safe_load((R / "docker-compose.yml").read_text()); g, m = c["services"]["gateway"], c["services"]["mosquitto"]
    assert g["cap_drop"] == ["ALL"] and g["read_only"] is True and "no-new-privileges:true" in g["security_opt"] and g["mem_limit"] and g["pids_limit"]
    assert g["environment"]["RIQ_ENV"] == "production" and "MQTT_SENSOR_USER" not in g["environment"]
    envs = {**g["environment"], **m["environment"]}; assert all("?" in v for k, v in envs.items() if k.endswith(("TOKEN", "PASS", "SECRET")))   # secrets required, no defaults
    assert g["ports"][0].startswith("127.0.0.1:") and "/api/ready" in " ".join(g["healthcheck"]["test"]) and "riq-health" in " ".join(m["healthcheck"]["test"]) and set(c["volumes"]) == {"mqdata", "riqdata"}
    assert (R / "docker" / "mosquitto-entrypoint.sh").exists() and any("entrypoint.sh" in v for v in m["volumes"])

def test_mosquitto_prod_config_denies_anonymous_and_pins_sensor_topics():
    t = (R / "mosquitto.docker.conf").read_text(); assert "allow_anonymous false" in t and "acl_file" in t and "password_file" in t
    a = (R / "mosquitto.acl").read_text(); assert "riq-sensor" not in a and "pattern write riq/%u/telemetry" in a and "pattern write riq/%u/alert" in a
    assert "pattern write riq/control" not in a and "pattern readwrite" not in a and "topic read $SYS/broker/uptime" in a
    tls = (R / "mosquitto.tls.conf").read_text(); assert "tlsv1.2" in tls and "/mosquitto/data/tls/server.key" in tls

def test_tls_override_healthcheck_uses_8883_ca_and_checks_key_mode():
    o = yaml.safe_load((R / "docker-compose.tls.yml").read_text()); h = " ".join(o["services"]["mosquitto"]["healthcheck"]["test"])
    assert "-p 8883" in h and "--cafile" in h and "stat -c %a" in h and "= 600" in h and o["services"]["gateway"]["environment"]["MQTT_PORT"] == "8883"

def test_dockerfile_non_root_and_runtime_deps_exclude_test_tools():
    d = (R / "Dockerfile").read_text(); assert "USER riq" in d and "RIQ_DEADLETTER=/data/" in d and "RIQ_DB=/data/" in d and "RIQ_OUTBOX=/data/" in d
    rt = (R / "requirements.txt").read_text(); assert "pytest" not in rt and "httpx" not in rt and all("==" in l for l in rt.split())
