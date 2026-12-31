# Changelog

What has changed for somebody who uses Railyard. Versions follow [Semantic Versioning](https://semver.org). The
[plan](docs/PLAN.md#142-conventions) says what that means here and how a version is released.

## 1.0.1 (2026-12-31)

Newer versions of what we build on. Feeds, tables, settings and reports are the same.

- **In the images:** AWS SDK 2.61.10, and in the simulator also lz4 1.17.1 and snappy 1.1.10.13.
- **Services:** the newest builds of the SFTP server and of the Docker proxy.
- **Tests:** MINA 2.2.10 instead of 2.2.4, which has five critical holes. Only the FTP server of the tests uses it, and no image
  contains it. Also H2 2.6.260, embedded-kafka 3.9.2 and ScalaCheck 1.20.0.
- **Tools:** Spotless 8.12.0, Checkstyle 14.6.0, scoverage 2.5.3, diff-cover 12.1.2, hadolint 2.20.0 and zizmor 1.34.0.
  Pre-commit hooks are pinned by commit.

### Good to know

- Marquez 0.51.1 is from March 2025, has known critical holes, and there is no newer version. `just scan` does not show them,
  because it looks at our own images only. Marquez starts only with `just up-all`: leave it off if you do not need the lineage.
- **To update:** `just up`. Your data stays.

## 1.0.0 (2026-12-30)

The first version. It has everything in the [plan](docs/PLAN.md), except for
[a few parts that nobody needs yet](docs/PLAN.md#19-what-was-planned-and-not-built).

### What it does

- **Receives** timetables, wagon movements and delay reports by FTP and SFTP, train messages from Kafka, the fleet from an old
  database and the weather from an HTTP API. Broken files and records are set aside, and the partner is told.
- **Answers** how long wagons wait in the yards, which trains were late and why, and when each loaded wagon will arrive. Nobody
  sees a result before it has passed its checks.
- **Watches** the data: late, unusual or unusable data and stuck runs lead to one mail, not to one every hour.
- **Corrects** the past on request, shows first what would change, and can take a correction back for seven days.
- **Reports** to three partners on working days, and sends a new version if something has changed.
- **Cleans up** after itself every night.
- **Simulates** a rail network with all these feeds and the mistakes that real partners make, and knows the truth about it.

Eighteen DAG files make twenty DAGs. The [README](README.md) is a guided tour.

### How it was checked

- 95 % coverage or more in every module, and mutation tests for the rules.
- A storm, a silent partner, a new message format, seven outages in the middle of the work and ten times the wagons. After each
  of them, the tables match what the simulator knows.

### Good to know

- It is made for one machine and one person. Before others may reach it, [a few things have to
  change](docs/security.md#what-is-not-protected).
- Spark 4.1 brings libraries with known holes that only a new version of Spark can close. `just scan` lists them. The few
  other findings that we accept are in `.trivyignore.yaml`, each with a reason and a date on which it comes back.
- **If you have used it before 1.0.0:** `just init` adds new settings to `.env`, then `just up`. Your data stays.
