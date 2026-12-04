"""Kiểm tra nhanh môi trường: Docker services, Kafka topic, dataset, PostgreSQL."""

from __future__ import annotations

import json
import subprocess

from . import config


def _run(cmd: list[str], timeout: int = 30) -> tuple[int, str]:
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout or p.stderr).strip()
    except Exception as exc:  # noqa: BLE001
        return 1, str(exc)


def run(skip: set[str] | None = None) -> dict:
    skip = skip or set()
    report: dict[str, object] = {}

    if "docker" not in skip:
        code, out = _run(["docker", "ps", "--format", "{{.Names}}|{{.Status}}"])
        services = {}
        if code == 0:
            for line in out.splitlines():
                name, _, status = line.partition("|")
                services[name] = status
        report["containers"] = services or {"error": out}

    if "kafka" not in skip:
        code, out = _run([
            "docker", "exec", "hw4-kafka",
            "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--list",
        ])
        report["kafka_topics"] = out.splitlines() if code == 0 else {"error": out}
        report["kafka_topic_exists"] = config.TOPIC in (out.splitlines() if code == 0 else [])

    if "spark" not in skip:
        code, out = _run(["docker", "exec", "hw4-spark", "/opt/spark/bin/spark-submit", "--version"])
        report["spark"] = out.splitlines()[0] if code == 0 and out else {"error": out}

    if "postgres" not in skip:
        try:
            from . import serving

            report["postgres"] = serving.verify()
        except Exception as exc:  # noqa: BLE001
            report["postgres"] = {"error": str(exc)}

    if "dataset" not in skip:
        report["dataset"] = {
            "exists": config.EVENTS_PATH.exists(),
            "path": str(config.EVENTS_PATH),
            "manifest": json.loads(config.MANIFEST_PATH.read_text(encoding="utf-8"))["dataset"]
            if config.MANIFEST_PATH.exists() else None,
        }

    return report


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False, indent=2))
