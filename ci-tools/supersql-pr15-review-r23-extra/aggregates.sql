\set ON_ERROR_STOP on
SELECT 'VERSION', current_setting('server_version_num');
CREATE TABLE tenk1(unique1 integer, unique2 integer);
INSERT INTO tenk1 VALUES (0, 7), (1, 9999), (2, 42);
SELECT 'CORRELATED_FIXTURE_ROWS', count(*) FROM tenk1;
SELECT 'DIRECT_MAX_CONTROL', max(unique2) FROM tenk1;
\set ON_ERROR_STOP off
SELECT
  (SELECT max((SELECT i.unique2 FROM tenk1 i WHERE i.unique1 = o.unique1)))
FROM tenk1 o;
\echo CORRELATED_AGGREGATE :SQLSTATE
\set ON_ERROR_STOP on
TRUNCATE tenk1;
INSERT INTO tenk1 SELECT i, i FROM generate_series(0, 99) AS s(i);
CREATE TABLE onek(unique1 integer);
INSERT INTO onek SELECT i FROM generate_series(0, 99) AS s(i);
SELECT 'FILTER_FIXTURE_ROWS', count(*) FROM tenk1;
SELECT 'FILTER_DIRECT_CONTROL', sum(unique1) FILTER (WHERE unique1 < 100) FROM tenk1;
\set ON_ERROR_STOP off
SELECT sum(unique1) FILTER (WHERE
  unique1 IN (SELECT unique1 FROM onek WHERE unique1 < 100)) FROM tenk1;
\echo SUBQUERY_FILTER_AGGREGATE :SQLSTATE
\set ON_ERROR_STOP on
DROP TABLE onek;
DROP TABLE tenk1;
