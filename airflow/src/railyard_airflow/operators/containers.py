"""What all containers have in common that our DAGs start."""

from __future__ import annotations

from functools import cached_property
from typing import Any

from airflow.providers.docker.operators.docker import DockerOperator

from railyard_airflow import settings


class LockedDockerOperator(DockerOperator):  # type: ignore[misc]
    """A container on our terms: next to the platform, cleaned up afterwards, without any rights.

    ``DockerOperator`` has parameters for giving a container more rights, but none for taking them
    away. So we do that where it talks to Docker.
    """

    def __init__(self, **kwargs: Any) -> None:
        defaults = {
            "docker_url": settings.docker_url(),
            # Docker would look for the directory on the host, not in the Airflow container.
            "mount_tmp_dir": False,
            "auto_remove": "force",
        }
        super().__init__(**(defaults | kwargs))

    @cached_property
    def cli(self) -> Any:
        """Docker's client, which starts everything without Linux capabilities."""
        client = super().cli
        create = client.create_host_config
        client.create_host_config = lambda **options: create(
            **options, cap_drop=["ALL"], security_opt=["no-new-privileges:true"], pids_limit=2048
        )
        return client
