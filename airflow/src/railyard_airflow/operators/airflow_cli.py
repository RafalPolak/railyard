"""Airflow's own command line, for the few things that only it can do."""

from __future__ import annotations

from typing import Any

from railyard_airflow import maintenance, settings
from railyard_airflow.operators.containers import LockedDockerOperator


class AirflowCliOperator(LockedDockerOperator):
    """One command of Airflow's command line, in a container of our own Airflow image.

    Tasks may not touch the database of Airflow. This container may, so it alone gets the password.
    """

    def __init__(self, **kwargs: Any) -> None:
        defaults = {
            "image": settings.job_image("airflow"),
            "network_mode": settings.platform_network(),
            "mem_limit": "1g",
        }
        super().__init__(**(defaults | kwargs))

    def execute(self, context: Any) -> Any:
        """The private environment does not show up in the rendered fields of the UI."""
        self._private_environment = maintenance.airflow_database()
        return super().execute(context)
