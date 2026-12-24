### Signal check

Is every arrival track open? Probes each external system every 15 minutes.

| Signal | Probe |
|---|---|
| `ftp_partner_a`, `ftp_partner_b` | log in, `PWD` |
| `sftp_infra_manager` | log in with host key verification, resolve `.` |
| `object_store` | `HeadBucket` on `railyard-landing` |
| `warehouse`, `legacy_tms` | `SELECT 1` |
| `kafka` | list topics (skipped without the `streaming` profile) |
| `weather_api` | one forecast request |

**Reading the grid.** A red `check_*` task means that system is DOWN after one retry. The run itself
stays green, because reporting an outage is this DAG doing its job. A red *run* means the signal box
broke, for example because results could not be recorded.

**Output.** One row per system and run in `ops.health_check`, and one mail per degraded run.

**When it alerts.** Open the red check's log, then `docker compose ps` and
`docker compose logs <service>`. See `docs/runbooks/local-stack.md`.
