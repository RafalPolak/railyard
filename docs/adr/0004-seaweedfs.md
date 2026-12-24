# 0004. SeaweedFS as the S3-compatible store

**Status:** accepted, 2026-12-24. Verified by Spike A.

## Decision
SeaweedFS (Apache-2.0) in `mini` mode, one container. It creates the four buckets at start-up, so no init container is
needed. Clients use path-style access and a custom endpoint; `LakeConfig` leaves both out when no endpoint is set, so
the same code runs on real S3.

## Consequences
- One admin identity for all clients. The per-bucket access policy of the plan (§6.1) is **not enforced locally**; it
  belongs in the production IAM setup.
