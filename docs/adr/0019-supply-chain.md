# 0019. Everything is pinned, one scanner looks at the finished images

**Status:** accepted, 2026-12-27 (Phase 6)

## Decision
- **Pinned by digest:** every image in the Compose files and Dockerfiles, and every GitHub action by commit. A tag can be moved to
  other content, a digest cannot. The version stays next to it for people. Renovate proposes updates (`renovate.json`), with
  Spark, Iceberg, Kafka and Jackson as one set (ADR-0003).
- **Pre-commit hooks by commit too** *(1.0.1)*: they run on the machine of whoever commits, and `zizmor` asks for it since 1.34.
  `pre-commit autoupdate --freeze` moves them and writes the version next to the commit.
- **One scanner, Trivy, on the images** as they are deployed. It knows Debian and Ubuntu packages, jars and Python packages, so it
  replaces `pip-audit` and the CycloneDX plugins for Gradle and Python that were planned. `just scan` also writes one list of
  parts (SBOM, CycloneDX) per image.
- **The gate** is what is severe, has a repair, and is ours to repair. Exceptions are in `.trivyignore.yaml`, each with a reason
  and a date on which it comes back.
- **The Spark distribution is reported and does not fail the scan.** About ninety findings are in the jars that Spark 4.1.4
  brings along. Only a new Spark can change them. What we can do is to give nobody a way to them: job containers publish no
  port, the driver listens on 127.0.0.1 only, and they reach nothing but the lake, the warehouse and the sources of their job.
- **Jars by checksum** *(review)*: Iceberg and the Postgres driver, which we add to the Spark image, are compared with a known
  SHA-256. They see every password of a job.
- **Workflows are scanned too** *(review)*: `zizmor`, before every commit and in CI. It found a branch name that went straight
  into a command. The checkout leaves no token on the disk.
- **Fewer rights:** all services run with `no-new-privileges`; our own images also without any Linux capability, and so do job
  containers and *(review)* all services that can do without: only the databases, FTP, SFTP, the Docker proxy and SeaweedFS
  need some. The user is written down in each Dockerfile, even where the base image has set it.
- **What nobody needs is removed** *(1.0.0)*, if it keeps turning up in the scan: `sudo` in the image of Airflow. An exception
  has to be renewed for every new hole, a program that is not there has none.

## Consequences
- The scan runs every night, not for every change: new findings appear without anybody having changed anything, and they should
  not stop somebody who repairs something else.
- Job containers have a writable root file system. Spark spills to `/tmp`, and a `tmpfs` there would count as their memory.
- An image that disappears from its registry cannot be replaced by another one with the same tag. That is the point.
