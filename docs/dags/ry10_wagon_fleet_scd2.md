### Wagon fleet (SCD2)

What was true about each wagon, and from when to when: `silver.dim_wagon`, from the operator's legacy database.

```
read_watermark → extract_increment → scd2_merge → dq_scd2 → commit_watermark → is_reconciliation_day → reconcile_deletes
read_consignment_watermark → load_consignments → commit_consignment_watermark
```

| Step | Worth knowing |
|---|---|
| `extract_increment` | Reads rows with an `updated_at` after the watermark, minus five minutes. A transaction that was still open then would be missed otherwise. Skipped if nothing has changed |
| `scd2_merge` | Works out the whole history of the wagons that have changed, from all changes ever recorded. Late, repeated or simultaneous changes make no difference |
| `commit_watermark` | Only now does the next run start later. If anything before fails, it reads the same again |
| `reconcile_deletes` | A deleted row leaves no trace, so all wagon numbers are compared: on Sundays at 03:00 UTC, or when you trigger the DAG with *Look for deleted wagons* |

**Consignment notes** say where a loaded wagon has to go. They come from the same database into `silver.consignment`, with a
watermark of their own. The arrival forecast (`ry14`) needs them. On a brand-new stack they wait until `ry02` has loaded the
places: until then `load_consignments` is skipped.

**Reading the table.** One row per version. `is_current` marks the version without an end. A wagon that has disappeared
has a current version with `is_deleted`.

```sql
SELECT * FROM lake.silver.dim_wagon WHERE valid_from <= :then AND (valid_to > :then OR valid_to IS NULL)
```

**What it cannot know.** The table `wagon` is overwritten in place. If a value changes twice between two runs, the first
change is lost. Keepers and repairs have rows of their own and are complete.

**When it fails.** *This looks like a broken source*: more than a fifth of the fleet was missing, so nothing was
deleted. Check the legacy database.
