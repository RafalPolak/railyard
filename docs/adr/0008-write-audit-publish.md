# 0008. Write-Audit-Publish with Iceberg branches

**Status:** accepted, 2026-12-24. The mechanism is verified by Spike A.

## Decision
Gold and critical silver tables are written to a branch `audit_<run>`, checked there, and published with
`fast_forward`. Blocking failures leave `main` untouched and keep the branch for investigation. A retry replaces its
own branch.

## Consequences
- Consumers never see unaudited data.
- `fast_forward` works per table. A multi-table publish (ry13) is therefore not atomic: all audits pass first, then the
  tables move one after the other, and the step must be safe to repeat.
