"""Spike B: DockerOperator through the socket proxy, exercising the job contract (ADR-0007)."""

from __future__ import annotations

import docker
import docker.errors
from airflow.providers.docker.exceptions import (
    DockerContainerFailedException,
    DockerContainerFailedSkipException,
)
from airflow.providers.docker.operators.docker import DockerOperator

PROXY = "tcp://docker-socket-proxy:2375"
IMAGE = "alpine:3.23"


def job(script: str) -> DockerOperator:
    return DockerOperator(
        task_id="job",
        image=IMAGE,
        command=["sh", "-c", script],
        docker_url=PROXY,
        network_mode="railyard_platform",
        mount_tmp_dir=False,
        auto_remove="force",
        skip_on_exit_code=10,
        mem_limit="64m",
    )


def outcome(script: str) -> object:
    try:
        return job(script).execute({})
    except Exception as error:
        return error


ok = outcome("""echo working; echo '{"status":"OK","rows_out":3}'""")
assert ok == '{"status":"OK","rows_out":3}', ok
print("PASS last stdout line becomes the XCom value")

skipped = outcome("exit 10")
assert isinstance(skipped, DockerContainerFailedSkipException), repr(skipped)
print("PASS exit 10 -> skip")

failed = outcome("echo boom; exit 20")
assert isinstance(failed, DockerContainerFailedException), repr(failed)
print(f"PASS exit 20 -> {type(failed).__name__}: {failed} | logs={failed.logs}")

reach = outcome("nc -z -w 3 seaweedfs 8333 && nc -z -w 3 warehouse-postgres 5432 && echo reachable")
assert reach == "reachable", reach
print("PASS job container resolves platform services by name")

client = docker.DockerClient(base_url=PROXY)
for name, call in {
    "volumes": client.volumes.list,
    "networks": client.networks.list,
    "info": client.info,
}.items():
    try:
        call()
    except docker.errors.APIError as error:
        assert error.status_code == 403, error
        print(f"PASS proxy blocks {name} (403)")
    else:
        raise AssertionError(f"proxy should block {name}")
print("SPIKE B PASSED")
