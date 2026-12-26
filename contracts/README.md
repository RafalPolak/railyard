# Contracts

What each feed looks like on the wire. The simulator is tested against these files, the parsers will be too, and
neither side shares code with the other (ADR-0009). All formats are inspired by real standards and simplified.

| Contract | Feed | Notes |
|---|---|---|
| `taf/wagon-movement-1.0.xsd` | Partner A wagon movements, XML | TAF TSI style. Times carry an offset |
| `csv/partner-b-movements.schema.json` | Partner B wagon movements, CSV | ISO-8859-2, `;`, CRLF, Polish headers. **Local times without an offset** |
| `csv/delay-reports.schema.json` | Delay reports and restatements, CSV | `_R<n>` files hold only the changed lines, with a higher `version` |
| `csv/ref-*.schema.json` | Reference data, CSV | Listed in `manifest.json` with checksum and row count |
| `reference/manifest.schema.json` | Reference data manifest | Uploaded last, so it never announces a file that is not there yet |
| `cif/timetable-1.0.layout.json` | Timetable, 80-column records | Local times, `H` = half a minute, midnight is implicit |
| `tms/schema.sql` | The operator's legacy fleet database | What we may read there, and what its timestamps mean |
| `weather/open-meteo-hourly.schema.json` | Weather API, JSON | Only the part that we use. Times must be UTC |
| `train-running/v1`, `v2` | Kafka `train-running.v1`, JSON | The `schema-version` header says which one. v2 splits the location and renames `event_ts` |

**CSV schemas** describe one row as a JSON object of strings. `x-csv` adds what JSON Schema cannot say: encoding,
delimiter, line ending and column order.

**Samples.** Every file in `samples/valid` satisfies its contract and every file in `samples/invalid` breaks it. The
first part of the file name is the contract.

## Timetable rules the layout cannot express

- Order: `HD`, then per schedule `BS BX LO LI… LT`, then `ZZ`. A cancellation (`C`) or a deletion (`D`) is a lone `BS`.
- A file without `ZZ` is truncated. Reject it.
- Overlays: for one train and date, `C` beats `O` and `N`, which beat `P`.
- Transactions: `N` new, `R` replaces the schedule with the same UID, start date and STP indicator, `D` deletes it.
- A full file (`F`) replaces everything. An update file (`U`) changes what is already there.
- Only the origin departure is anchored to the calendar. Every later time is an elapsed time from it: see ADR-0011.
