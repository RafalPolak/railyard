-- Every assert_true fails the script (and the container) when the claim does not hold.
SELECT assert_true(current_timezone() = 'UTC', 'session time zone must be UTC');

CREATE NAMESPACE IF NOT EXISTS lake.spike;
DROP TABLE IF EXISTS lake.spike.yard_dwell PURGE;
CREATE TABLE lake.spike.yard_dwell (yard STRING, day DATE, dwell_h DOUBLE)
  USING iceberg PARTITIONED BY (day);

-- 1. Write and read through S3FileIO.
INSERT INTO lake.spike.yard_dwell VALUES
  ('Northgate', DATE'2026-03-28', 11.5), ('Eastfield', DATE'2026-03-28', 9.0);
SELECT assert_true(count(*) = 2, 'insert') FROM lake.spike.yard_dwell;

-- 2. MERGE is an idempotent upsert: running it twice changes nothing the second time.
CREATE TEMPORARY VIEW updates AS SELECT * FROM VALUES
  ('Northgate', DATE'2026-03-28', 12.0), ('Southport', DATE'2026-03-28', 7.5) AS t(yard, day, dwell_h);
MERGE INTO lake.spike.yard_dwell t USING updates s ON t.yard = s.yard AND t.day = s.day
  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
MERGE INTO lake.spike.yard_dwell t USING updates s ON t.yard = s.yard AND t.day = s.day
  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *;
SELECT assert_true(count(*) = 3 AND sum(dwell_h) = 28.5, 'merge') FROM lake.spike.yard_dwell;

-- 3. Write-Audit-Publish: a write to the audit branch is invisible on main until fast-forward.
ALTER TABLE lake.spike.yard_dwell SET TBLPROPERTIES ('write.wap.enabled' = 'true');
ALTER TABLE lake.spike.yard_dwell CREATE OR REPLACE BRANCH audit_run1;
SET spark.wap.branch = audit_run1;
INSERT INTO lake.spike.yard_dwell VALUES ('Northgate', DATE'2026-03-29', 10.0);
RESET spark.wap.branch;
SELECT assert_true(count(*) = 3, 'audit write leaked to main')
  FROM lake.spike.yard_dwell VERSION AS OF 'main';
SELECT assert_true(count(*) = 4, 'audit branch')
  FROM lake.spike.yard_dwell VERSION AS OF 'audit_run1';
CALL lake.system.fast_forward('lake.spike.yard_dwell', 'main', 'audit_run1');
ALTER TABLE lake.spike.yard_dwell DROP BRANCH audit_run1;
SELECT assert_true(count(*) = 4, 'publish') FROM lake.spike.yard_dwell;

-- 4. Snapshots exist for time travel (ry14) and rollback (ry16).
SELECT assert_true(count(*) >= 3, 'history') FROM lake.spike.yard_dwell.snapshots;

DROP TABLE lake.spike.yard_dwell PURGE;
DROP NAMESPACE lake.spike;
SELECT 'SPIKE A PASSED' AS result;
