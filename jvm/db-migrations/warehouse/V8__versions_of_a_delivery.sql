-- A report can return to an earlier content: somebody corrects the past, and then takes the correction back. The partner
-- then has to get the same bytes again, as the newest version. So a delivery is known by where it was put, and not by
-- what was in it.
ALTER TABLE ops.delivery_ledger
    DROP CONSTRAINT delivery_ledger_pkey,
    ADD PRIMARY KEY (partner, remote_path);
