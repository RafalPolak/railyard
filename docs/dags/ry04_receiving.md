### Receiving

Brings files from partner servers into the landing zone. One DAG per server, generated from
`dags/config/sources.yaml`: a new partner is a new entry there, plus a connection and a pool of the
same name.

```
wait_for_files → list_new_files → transfer (mapped) → register_files → archive_remote
```

| Task | Does |
|---|---|
| `wait_for_files` | Waits in the triggerer until there are complete files. An empty server skips the run |
| `list_new_files` | Leaves out what was received before in the same version. Stops the run if nothing is left |
| `transfer` | Up to 40 files per mapped task: download, hash, upload to `inbox/`, waybill to `manifests/` |
| `register_files` | Books files and deliveries. New content updates `landing.inbox`; pure duplicates do not |
| `archive_remote` | Moves the files to `<outbox>/archive/YYYY/MM/DD` on the server, if we may |

**When is a file complete?** Each partner has its own promise: a `.done` marker, a rename from
`.part`, or simply a size that stops changing.

**When a file is replaced while we work,** nothing gets lost. If its size is no longer that of the listing, it is left for the next
run, because it could be half old and half new. And it is only archived if it still looks as it did in the listing.

**Nothing is taken twice.** The key in the landing zone contains the hash, so a repeated transfer
writes the same object. The same content under another name is booked as a duplicate.

**When it fails.** `transfer` is repeated for about two and a half minutes. After that the files are still on the server and
the next run takes them. Check the server with `ry01_signal_check`.
