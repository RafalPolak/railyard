# 0008. Write-Audit-Publish with Iceberg branches

**Status:** accepted, 2026-12-24. The mechanism is verified by Spike A. Implemented for all gold tables in Phase 4.

## Decision
Gold and critical silver tables are written to a branch `audit_<run>`, checked there, and published with
`fast_forward`. Blocking failures leave `main` untouched and keep the branch for investigation. A retry replaces its
own branch.

*(Phase 4)* Silver tables are not written this way. They are audited after they are written, and consumers wait for the asset
event, which only comes after a good audit (ADR-0013). Gold is different: dashboards and people read it at any time.

The branch is named after the DAG run, so the jobs that write, audit and publish find it without passing its name on. It
starts at the published state, and it is dropped once it is published.

## Consequences
- Consumers never see unaudited data.
- `fast_forward` works per table. A multi-table publish (ry13) is therefore not atomic: all audits pass first, then the
  tables move one after the other, and the step must be safe to repeat.
- A branch can only be published if nothing else was published since it began. Each gold table has one DAG that writes to it,
  with one run at a time.
- The branch of a run that has failed for good expires after a week, with the next expiry of snapshots.
- The copies for dashboards (schema `mart`) follow in one transaction for all tables of a DAG, so they always fit together.
