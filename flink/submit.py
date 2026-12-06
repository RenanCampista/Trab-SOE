"""Aguarda o cluster Flink e submete um único job de processamento."""

import json
import os
import subprocess
import time
from urllib.error import URLError
from urllib.request import urlopen


def main():
    """Aguarda dois slots e evita submissão duplicada em um cluster já ativo."""
    address = "flink-jobmanager:8081"
    for _ in range(90):
        try:
            with urlopen(f"http://{address}/overview", timeout=3) as response:
                overview = json.load(response)
            if overview["jobs-running"] > 0:
                print("Já existe um job executando no cluster dedicado ao AeroMonitor.")
                return
            if overview["slots-available"] >= 2:
                break
        except (URLError, TimeoutError):
            pass
        time.sleep(2)
    else:
        raise SystemExit("O cluster Flink não disponibilizou dois slots.")

    command = [
        "/opt/flink/bin/flink",
        "run",
        "-d",
        "-m",
        address,
        "-pyclientexec",
        "/opt/flink-python/bin/python",
        "-pyexec",
        "/opt/flink-python/bin/python",
        "-py",
        "/opt/aeromonitor/src/aeromonitor/flink_job.py",
    ]
    if checkpoint := os.getenv("FLINK_RESTORE_PATH"):
        command.extend(["-s", checkpoint])
    subprocess.run(command, check=True)


if __name__ == "__main__":
    main()
