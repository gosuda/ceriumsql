SELECT 'VERSION', current_setting('server_version_num');
CREATE TABLE pr15_native_gset (v integer);
BEGIN;
INSERT INTO pr15_native_gset VALUES (7);
SELECT pg_current_xact_id()::text AS assigned \gset
COMMIT;
\echo GSET_COMMIT :SQLSTATE
SELECT 'GSET_IDLE', pg_current_xact_id_if_assigned() IS NULL;
SELECT 'GSET_INSERT', v FROM pr15_native_gset;
CREATE TABLE pr15_native_cursor (n integer);
INSERT INTO pr15_native_cursor VALUES (10), (20), (30);
BEGIN;
DECLARE native_dead CURSOR FOR SELECT n/0 FROM pr15_native_cursor ORDER BY n;
DECLARE native_live CURSOR FOR SELECT n FROM pr15_native_cursor ORDER BY n;
FETCH 1 FROM native_live;
SAVEPOINT first;
\set ON_ERROR_STOP off
FETCH 10 FROM native_dead;
\echo FIRST_ROW_ERROR :SQLSTATE
\set ON_ERROR_STOP on
ROLLBACK TO SAVEPOINT first;
RELEASE SAVEPOINT first;
SAVEPOINT second;
\set ON_ERROR_STOP off
FETCH 10 FROM native_dead;
\echo FAILED_CURSOR :SQLSTATE
\set ON_ERROR_STOP on
ROLLBACK TO SAVEPOINT second;
RELEASE SAVEPOINT second;
FETCH 10 FROM native_live;
\echo HEALTHY_CURSOR :SQLSTATE
ROLLBACK;

SELECT 'LEXICAL_STRING', '\gset
continued';
DO $body$ BEGIN
RAISE NOTICE '\gset';
END $body$;
\echo DOLLAR_CONTROL :SQLSTATE
SELECT 'LEXICAL_COMMENT', /* \gset
still a comment */ 1;
SELECT 'LEXICAL_LINE', 1 -- \gset
+ 2;
