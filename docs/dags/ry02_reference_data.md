### Reference data

Keeps the master data in schema `ref` in step with the network registry: locations, the location
code crosswalk, wagon types, railway undertakings and delay codes.

```
fetch_manifest → detect_changes ─(nothing new: stop)─┬→ load_<table> ×5 → validate_integrity → mark_loaded
```

| Task | Does |
|---|---|
| `fetch_manifest` | Reads `ref/manifest.json` from FTP. Skipped if the registry has not published yet |
| `detect_changes` | Compares checksums with `ops.file_registry` and stops the run if nothing is new |
| `load_<table>` | Lands the raw file, checks every row, then upserts in one transaction. Skipped if unchanged |
| `validate_integrity` | Every code belongs to a location, every location has a TAF code, every yard knows its tracks |
| `mark_loaded` | Marks the files as loaded and updates the `ref.*` assets |

**All or nothing.** One bad row rejects its file; the log lists the first ten errors. A file that does
not match the manifest's checksum is fetched again a little later, because the registry may be replacing it.

**Nothing is deleted.** Rows that disappear from the registry get `active = false`.

**When it fails.** Good files of the same run are already in the tables but not marked as loaded, so
the next run loads and checks them again. Fix the file at the source, then trigger the DAG.
