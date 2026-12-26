# 0002. Compute runs in containers, launched through a Docker socket proxy

**Status:** accepted, 2026-12-24. Verified by Spike B.

## Context
Jobs are Java and Scala. They must be versioned, runnable without Airflow, and must not share its process.

## Decision
`DockerOperator` starts one container per job on the `railyard_jobs` network (Phase 3; `railyard_platform` before). It talks to `docker-socket-proxy`,
never to the raw socket, and only the scheduler can reach the proxy (internal network `docker-api`).
Production replaces this with `KubernetesPodOperator`; the job contract (0007) stays the same.

## Consequences
- Verified: log streaming, last stdout line as XCom, exit-code mapping, name resolution of platform services.
- `mount_tmp_dir=False` is required, and jobs get no bind mounts: Docker resolves mount paths on the host.
- The proxy blocks volumes, networks and info (403). It is **not** a full sandbox: whoever may create containers can
  mount the host's disk. This is acceptable on a developer machine only.
