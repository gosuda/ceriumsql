\set ON_ERROR_STOP on
SELECT 'VERSION', current_setting('server_version_num');
CREATE TABLE test_01(a int, b int, c int);
ALTER TABLE test_01 DROP COLUMN a;
SET plpgsql.extra_errors TO 'strict_multi_assignment';
\set ON_ERROR_STOP off
DO $$
DECLARE
  t test_01;
BEGIN
  SELECT 1 INTO t; -- should fail;
END;
$$;
\echo PL_COMMENT :SQLSTATE
DO $$
DECLARE
  t test_01;
BEGIN
  SELECT 1 INTO t;
END;
$$;
\echo PL_NO_COMMENT :SQLSTATE
DO $$
DECLARE
  t test_01;
BEGIN
  SELECT 1, 2 INTO t; -- should be valid;
END;
$$;
\echo PL_VALID_ASSIGNMENT :SQLSTATE
DO $body$
DECLARE
  t test_01;
BEGIN
  PERFORM $literal$literal; -- not a comment$literal$;
  SELECT 1 INTO t;
END;
$body$;
\echo PL_DOLLAR_LITERAL :SQLSTATE
DO $body$
DECLARE
  t test_01;
BEGIN
  PERFORM 'literal; -- not a comment';
  SELECT 1 INTO t;
END;
$body$;
\echo PL_QUOTED_LITERAL :SQLSTATE
SELECT 1; -- trailing top-level comment
\echo PL_VALID_TRAILING_COMMENT :SQLSTATE
SELECT 1/0; -- rejected trailing top-level comment
\echo PL_REJECTED_TRAILING_COMMENT :SQLSTATE
SELECT 'semicolon; -- quoted literal';
\echo PL_QUOTED_TEXT_CONTROL :SQLSTATE
SELECT $literal$semicolon; -- dollar literal$literal$;
\echo PL_DOLLAR_TEXT_CONTROL :SQLSTATE
SELECT 'first line
semicolon; -- multiline literal
last line';
\echo PL_MULTILINE_TEXT_CONTROL :SQLSTATE
SELECT ('first line
semicolon; -- multiline literal
last line')::integer;
\echo PL_MULTILINE_REJECTION :SQLSTATE
DO $body$
DECLARE
  t test_01;
BEGIN
  /* outer comment ; -- data
     /* inner comment ; -- data */
  */
  SELECT 1 INTO t;
END;
$body$;
\echo PL_NESTED_COMMENT_REJECTION :SQLSTATE
SELECT v FROM pr15_repeat_table;
\echo PL_REPEAT_MISSING_BEFORE :SQLSTATE
CREATE TABLE pr15_repeat_table(v integer);
INSERT INTO pr15_repeat_table VALUES (7);
SELECT v FROM pr15_repeat_table;
\echo PL_REPEAT_PRESENT :SQLSTATE
DROP TABLE pr15_repeat_table;
SELECT v FROM pr15_repeat_table;
\echo PL_REPEAT_MISSING_AFTER :SQLSTATE
\set ON_ERROR_STOP on
RESET plpgsql.extra_errors;
DROP TABLE test_01;
