-- Only now does detect_changes believe that these files are loaded. If a run stops before this
-- statement, the next one loads the files again.
UPDATE ops.file_registry
SET status = 'PARSED', processed_at = now()
WHERE dag_id = %(dag_id)s AND run_id = %(run_id)s AND status = 'RECEIVED'
