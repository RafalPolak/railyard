"""The containers of the stack under test: find them, kill them, measure them."""

import os
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager

import docker
from docker.errors import APIError, NotFound

DOWN_FOR_S = 15
MIB = 1024 * 1024


class Yard:
    """The containers of this stack, and only of this one."""

    def __init__(self) -> None:
        self.docker = docker.from_env()
        self.project = os.environ["PROJECT"]

    def find(self, **filters) -> list:
        """Containers come and go, also while we look at them."""
        return self.docker.containers.list(all=True, ignore_removed=True, filters=filters)

    def service(self, name: str):
        labels = [
            f"com.docker.compose.project={self.project}",
            f"com.docker.compose.service={name}",
        ]
        [container] = self.find(label=labels)
        return container

    def job(self, name: str):
        """The running container of a job, if there is one."""
        for container in self.find(network=f"{self.project}_jobs", status="running"):
            if (container.attrs["Config"]["Cmd"] or [""])[0] == name:
                return container
        return None

    def wait_for_job(self, name: str, timeout: int = 400):
        return wait_for(lambda: self.job(name), f"{name} never started", timeout)

    def wait_until_healthy(self, name: str) -> None:
        def healthy() -> bool:
            state = self.service(name).attrs["State"]
            return state["Running"] and state["Health"]["Status"] == "healthy"

        wait_for(healthy, f"{name} does not come back", 180)

    @contextmanager
    def without(self, name: str) -> Iterator[None]:
        """Kills a service without a warning and starts it again some seconds later."""
        self.service(name).kill()
        try:
            yield
            time.sleep(DOWN_FOR_S)
        finally:
            self.service(name).start()
            self.wait_until_healthy(name)


def wait_for(condition: Callable, complaint: str, timeout: int, every: float = 0.5):
    deadline = time.monotonic() + timeout
    while not (result := condition()):
        assert time.monotonic() < deadline, complaint
        time.sleep(every)
    return result


class Scales(threading.Thread):
    """Weighs all containers of the stack every few seconds, the way `docker stats` does."""

    def __init__(self, yard: Yard, every: float = 3) -> None:
        super().__init__(daemon=True)
        self.yard, self.every = yard, every
        self.done = threading.Event()
        #: Job to the most memory it has used, and what it is allowed to use, in MiB
        self.jobs: dict[str, tuple[float, float]] = {}
        #: All long-running services together, in MiB
        self.services = 0.0

    def run(self) -> None:
        while not self.done.wait(self.every):
            self.weigh()

    def weigh(self) -> None:
        for container in self.yard.find(network=f"{self.yard.project}_jobs", status="running"):
            if "com.docker.compose.project" not in container.labels:
                used, limit = self._memory(container)
                name = (container.attrs["Config"]["Cmd"] or ["?"])[0]
                self.jobs[name] = (max(used, self.jobs.get(name, (0, 0))[0]), limit)
        project = f"com.docker.compose.project={self.yard.project}"
        services = [
            self._memory(container)[0]
            for container in self.yard.find(label=project, status="running")
            if container.labels.get("com.docker.compose.oneoff") != "True"
        ]
        self.services = max(self.services, sum(services))

    def _memory(self, container) -> tuple[float, float]:
        try:
            stats = self.yard.docker.api.stats(container.id, stream=False, one_shot=True)
            memory = stats["memory_stats"]
            # Cached files do not count: the kernel gives them back when somebody needs the room.
            used = memory["usage"] - memory["stats"].get("inactive_file", 0)
            return used / MIB, memory["limit"] / MIB
        except (APIError, NotFound, KeyError):  # it has just ended
            return 0, 0
