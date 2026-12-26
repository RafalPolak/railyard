### Train running

Where the trains are, planned against actual, in `silver.train_running`. Reads the Kafka topic `train-running.v1` every
ten minutes.

```
read_watermark → stream_to_bronze → silver_running ─┬→ dq → commit_watermark
                                                    └→ detect_running_anomalies → notify
```

| Step | Worth knowing |
|---|---|
| `stream_to_bronze` | Reads from the stored offsets to the current end. Skipped if there is nothing new. Understands both message versions |
| `silver_running` | One row per train, place and kind of event, next to its plan. Works the affected days out again, and also days whose timetable has arrived in the meantime |
| `detect_running_anomalies` | A train that lost more than 20 minutes since the last timing point is worth one mail. If its timetable comes late, so does the mail |
| `commit_watermark` | Stores the offsets. If anything before fails, the next run reads the same messages again and recognises them |

**Messages that cannot be read** go to the topic `train-running.dlq`, with the problem and the original offset in the
headers, and to `bronze.train_running_rejects`.

**Without the `streaming` profile** the DAG skips itself, if `RAILYARD_STREAMING_ENABLED` is `false`.

**When it fails.** To read the whole topic again: `DELETE FROM ops.watermarks WHERE pipeline = 'ry11_train_running'`.
