-- Run as admin after `python -m storage init-control` creates the application tables.
\connect control
GRANT USAGE ON SCHEMA m04 TO m04_worker, m04_readonly, m04_ingestion, m04_canonical;
GRANT SELECT ON ALL TABLES IN SCHEMA m04 TO m04_worker, m04_readonly, m04_ingestion, m04_canonical;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA m04 FROM m04_worker, m04_readonly;
GRANT INSERT, UPDATE ON m04.sources, m04.publications, m04.batches TO m04_ingestion;
GRANT INSERT, UPDATE ON m04.operations, m04.heads, m04.dirty TO m04_canonical;
GRANT UPDATE ON m04.sources TO m04_canonical;
GRANT INSERT, UPDATE ON m04.owners TO m04_ingestion, m04_canonical;
ALTER TABLE m04.owners ENABLE ROW LEVEL SECURITY;
CREATE POLICY ingestion_owners ON m04.owners TO m04_ingestion
    USING (id LIKE 'publication:%') WITH CHECK (id LIKE 'publication:%');
CREATE POLICY canonical_owners ON m04.owners TO m04_canonical
    USING (id = 'canonical') WITH CHECK (id = 'canonical');
CREATE POLICY owner_inspection ON m04.owners FOR SELECT TO m04_worker, m04_readonly USING (true);
\connect iceberg
GRANT SELECT ON ALL TABLES IN SCHEMA public TO m04_worker, m04_readonly;
