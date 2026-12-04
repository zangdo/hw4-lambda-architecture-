"""Điều khiển các job Spark chạy trong container `hw4-spark`."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import time
from urllib.parse import urlparse

from . import config

CONTAINER = "hw4-spark"
SPARK_HOME = os.environ.get("SPARK_HOME", "/opt/spark")
JOBS_DIR = "/opt/jobs"
NATIVE = os.environ.get("HW4_NATIVE", "0") == "1"
JARS_ARG = '--jars "$(ls /opt/jobs/jars/*.jar | paste -sd, -)"'
# Đưa jar vào classpath của driver JVM: cần cho Class.forName/DriverManager trong
# foreachBatch (--jars chỉ nạp vào user classloader của Spark).
JARS_CP = '--conf "spark.driver.extraClassPath=$(ls /opt/jobs/jars/*.jar | paste -sd: -)"'

JAR_SPECS = [
    ("postgresql-42.7.4.jar",
     "https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar"),
    ("spark-sql-kafka-0-10_2.12-3.5.5.jar",
     "https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.5/"
     "spark-sql-kafka-0-10_2.12-3.5.5.jar"),
    ("spark-token-provider-kafka-0-10_2.12-3.5.5.jar",
     "https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.5/"
     "spark-token-provider-kafka-0-10_2.12-3.5.5.jar"),
    ("kafka-clients-3.4.1.jar",
     "https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar"),
    ("commons-pool2-2.11.0.jar",
     "https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.0/commons-pool2-2.11.0.jar"),
]

JARS_DIR = config.ROOT / "spark" / "jars"


def _jars_csv() -> str:
    return ",".join(str(p) for p in sorted(JARS_DIR.glob("*.jar")))


def _jars_pathsep() -> str:
    return os.pathsep.join(str(p) for p in sorted(JARS_DIR.glob("*.jar")))


def _native_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    """Env cho spark-submit chạy native (không Docker): trỏ path/DSN về máy host."""
    u = urlparse(config.PG_DSN)
    env = dict(os.environ)
    env.update({
        "HW4_DATA": str(config.DATA_DIR),
        "HW4_RAW": str(config.RAW_DIR),
        "HW4_JDBC": f"jdbc:postgresql://{u.hostname}:{u.port or 5432}{u.path}",
        "HW4_PG_USER": u.username or "hw4",
        "HW4_PG_PASSWORD": u.password or "hw4",
        "HW4_KAFKA_INTERNAL": config.KAFKA_BOOTSTRAP,
    })
    tag = (extra or {}).get("HW4_TAG", "run")
    env["HW4_PROGRESS_LOG"] = str(config.LOG_DIR / f"speed_progress_{tag}.jsonl")
    env.update(extra or {})
    return env


def _spark_submit_cmd(script: str, cores: int, memory: str,
                      extra_conf: dict[str, str] | None = None) -> list[str]:
    binary = shutil.which("spark-submit") or f"{SPARK_HOME}/bin/spark-submit"
    cmd = [binary, "--master", f"local[{cores}]", "--driver-memory", memory,
           "--conf", f"spark.sql.shuffle.partitions={max(2, cores * 2)}",
           "--conf", "spark.ui.enabled=false"]
    for k, v in (extra_conf or {}).items():
        cmd += ["--conf", f"{k}={v}"]
    # Native: đưa jar vào classpath của driver JVM để Class.forName/DriverManager hoạt động
    cmd += ["--conf", f"spark.driver.extraClassPath={_jars_pathsep()}"]
    cmd += ["--jars", _jars_csv(), str(config.ROOT / "spark" / script)]
    return cmd


def fetch_jars(force: bool = False) -> dict:
    """Tải connector Kafka + JDBC driver về spark/jars (mount vào container)."""
    import requests

    JARS_DIR.mkdir(parents=True, exist_ok=True)
    result = {}
    for name, url in JAR_SPECS:
        dest = JARS_DIR / name
        if dest.exists() and dest.stat().st_size > 1000 and not force:
            result[name] = "cached"
            continue
        with requests.get(url, timeout=120) as resp:
            resp.raise_for_status()
            dest.write_bytes(resp.content)
        result[name] = f"{dest.stat().st_size // 1024} KiB"
    return result


def _run(cmd: list[str], timeout: int = 900) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8",
                          errors="replace", timeout=timeout)


def exec_shell(script: str, env: dict[str, str] | None = None, timeout: int = 60) -> dict:
    cmd = ["docker", "exec"]
    for k, v in (env or {}).items():
        cmd += ["-e", f"{k}={v}"]
    cmd += [CONTAINER, "/bin/bash", "-lc", script]
    p = _run(cmd, timeout=timeout)
    return {"code": p.returncode, "out": (p.stdout or "").strip(), "err": (p.stderr or "").strip()}


def submit(script: str, cores: int = 2, memory: str = "2g", extra_conf: dict[str, str] | None = None,
           env: dict[str, str] | None = None, timeout: int = 900) -> dict:
    """spark-submit một job trong container, trả về kết quả + stdout."""
    env = dict(env or {})
    t0 = time.time()
    if NATIVE:
        p = subprocess.run(_spark_submit_cmd(script, cores, memory, extra_conf),
                           capture_output=True, text=True, encoding="utf-8",
                           errors="replace", timeout=timeout, env=_native_env(env))
        return {"code": p.returncode, "out": (p.stdout or "").strip(),
                "err": (p.stderr or "").strip(), "elapsed_s": round(time.time() - t0, 2),
                "config": {"cores": cores, "memory": memory}}

    conf = " ".join(f"--conf {k}={v}" for k, v in (extra_conf or {}).items())
    spark_submit = (
        f"{SPARK_HOME}/bin/spark-submit "
        f"--master local[{cores}] --driver-memory {memory} "
        f"--conf spark.sql.shuffle.partitions={max(2, cores * 2)} "
        f"--conf spark.ui.enabled=false {conf} "
        f"{JARS_CP} {JARS_ARG} "
        f"{JOBS_DIR}/{script}"
    )
    t0 = time.time()
    res = exec_shell(spark_submit, env=env, timeout=timeout)
    res["elapsed_s"] = round(time.time() - t0, 2)
    res["config"] = {"cores": cores, "memory": memory}
    return res


def start_speed(tag: str = "run", cores: int = 2, memory: str = "2g",
                trigger: str = "1 second", checkpoint: str | None = None,
                extra_conf: dict[str, str] | None = None, mode: str = "baseline") -> dict:
    """Chạy speed job nền trong container; trả về PID."""
    checkpoint = checkpoint or f"/data/checkpoints/speed_{tag}"
    log = f"/data/logs/speed_{tag}.log"
    env = {"HW4_TAG": tag, "HW4_TRIGGER": trigger, "HW4_CHECKPOINT": checkpoint}
    script = "speed_job_fast.py" if mode == "fast" else "speed_job.py"

    if NATIVE:
        checkpoint = str(config.CHECKPOINT_DIR / f"speed_{tag}")
        log = str(config.LOG_DIR / f"speed_{tag}.log")
        env["HW4_CHECKPOINT"] = checkpoint
        cmd = _spark_submit_cmd(script, cores, memory, extra_conf)
        shell = "nohup " + " ".join(shlex.quote(c) for c in cmd) + f" > {shlex.quote(log)} 2>&1 & echo $!"
        p = subprocess.run(["bash", "-lc", shell], capture_output=True, text=True,
                           env=_native_env(env), timeout=60)
        return {"pid": (p.stdout or "").strip(), "checkpoint": checkpoint, "log": log,
                "mode": mode, "script": script, "env": env}

    conf = " ".join(f"--conf {k}={v}" for k, v in (extra_conf or {}).items())
    cmd = (f"nohup {SPARK_HOME}/bin/spark-submit --master local[{cores}] "
           f"--driver-memory {memory} --conf spark.ui.enabled=false {conf} "
           f"{JARS_CP} {JARS_ARG} {JOBS_DIR}/{script} "
           f"> {log} 2>&1 & echo $!")
    res = exec_shell(cmd, env=env, timeout=60)
    return {"pid": res["out"].strip(), "checkpoint": checkpoint, "log": log,
            "mode": mode, "script": script, "env": env}


def stop_speed(timeout: float = 60.0) -> dict:
    if NATIVE:
        subprocess.run(["bash", "-lc", "pkill -f 'speed_job' || true"], capture_output=True, timeout=30)
        deadline = time.time() + timeout
        while time.time() < deadline:
            p = subprocess.run(["bash", "-lc", "pgrep -f 'speed_job' || true"],
                               capture_output=True, text=True)
            if not (p.stdout or "").strip():
                return {"stopped": True}
            time.sleep(1)
        return {"stopped": False, "note": "process vẫn còn sau timeout"}

    exec_shell("pkill -f 'speed_job' || true", timeout=30)
    deadline = time.time() + timeout
    while time.time() < deadline:
        res = exec_shell("pgrep -f 'speed_job' || true")
        if not res["out"].strip():
            return {"stopped": True}
        time.sleep(1)
    return {"stopped": False, "note": "process vẫn còn sau timeout"}


def speed_running() -> bool:
    if NATIVE:
        p = subprocess.run(["bash", "-lc", "pgrep -f 'speed_job' || true"],
                           capture_output=True, text=True)
        return bool((p.stdout or "").strip())
    return bool(exec_shell("pgrep -f 'speed_job' || true")["out"].strip())


def batch(cores: int = 2, memory: str = "2g", timeout: int = 900,
          extra_conf: dict[str, str] | None = None) -> dict:
    return submit("batch_job.py", cores=cores, memory=memory, extra_conf=extra_conf, timeout=timeout)


def parse_json_line(stdout: str) -> dict | None:
    """Lấy dòng JSON cuối cùng do job in ra."""
    for line in reversed(stdout.splitlines()):
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                return json.loads(line)
            except json.JSONDecodeError:
                continue
    return None

