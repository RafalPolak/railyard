# 0010. 95 % line and branch coverage per module

**Status:** accepted, 2026-12-24

## Decision
| Stack | Tool | Gate |
|---|---|---|
| Python | coverage.py | **one combined line-and-branch figure** ≥ 95 % for `railyard_airflow` and `dags`; `diff-cover` ≥ 95 % on new code |
| Java | JaCoCo | LINE ≥ 95 % and BRANCH ≥ 95 % per module |
| Scala | scoverage | statement ≥ 95 % and branch ≥ 95 % per module |

Allowed exclusions: generated code, `if TYPE_CHECKING:`, abstract `raise NotImplementedError`. Gates are never lowered.

## Consequences
- coverage.py cannot gate lines and branches separately, hence the combined figure.
- All three gates were seen failing on uncovered code on 2026-12-24, not only passing.
- Integrity rules are themselves tested against bad DAGs. A rule that never fires looks like clean code.
