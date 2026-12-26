-- The account of Grafana. It can read results and the books, and change nothing. Flyway runs this file again when
-- the password changes, because the checksum of a repeatable migration covers the values of its placeholders.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'dashboards') THEN
        CREATE ROLE dashboards LOGIN;
    END IF;
END
$$;
ALTER ROLE dashboards PASSWORD '${dashboards_password}' CONNECTION LIMIT 20;
ALTER ROLE dashboards SET statement_timeout = '15s';
GRANT USAGE ON SCHEMA mart, ops, ref TO dashboards;
GRANT SELECT ON ALL TABLES IN SCHEMA mart, ops, ref TO dashboards;
ALTER DEFAULT PRIVILEGES IN SCHEMA mart, ops, ref GRANT SELECT ON TABLES TO dashboards;
