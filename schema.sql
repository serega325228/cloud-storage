-- Optional psql bootstrap for empty development databases. Normally the API
-- applies and records these migrations itself before opening storage.
\set ON_ERROR_STOP on
BEGIN;
\ir migrations/202612260001_baseline.sql
\ir migrations/202612260002_copies_and_links.sql
\ir migrations/202612270001_index_clone.sql
\ir migrations/202612270002_search_cursors.sql
\ir migrations/202612270003_copy_index.sql
COMMIT;
