\set ON_ERROR_STOP on
SELECT 'VERSION', current_setting('server_version_num');
CREATE USER pr15_review_trigger_user;
CREATE TABLE pr15_review_trigger_table(f1 integer);
GRANT SELECT, TRIGGER ON TABLE pr15_review_trigger_table TO pr15_review_trigger_user;
\set ON_ERROR_STOP off
DROP USER pr15_review_trigger_user;
\echo TRIGGER_FIRST_DROP :SQLSTATE
SELECT 'TRIGGER_ROLE_AFTER_FIRST_DROP', count(*) FROM pg_roles WHERE rolname = 'pr15_review_trigger_user';
REVOKE SELECT ON pr15_review_trigger_table FROM pr15_review_trigger_user;
\echo TRIGGER_PARTIAL_REVOKE :SQLSTATE
SELECT 'TRIGGER_PRIVILEGES_AFTER_REVOKE',
  has_table_privilege('pr15_review_trigger_user', 'pr15_review_trigger_table', 'TRIGGER'),
  has_table_privilege('pr15_review_trigger_user', 'pr15_review_trigger_table', 'SELECT');
DROP USER pr15_review_trigger_user;
\echo TRIGGER_REMAINING_DROP :SQLSTATE
SELECT 'TRIGGER_ROLE_AFTER_SECOND_DROP', count(*) FROM pg_roles WHERE rolname = 'pr15_review_trigger_user';
REVOKE TRIGGER ON pr15_review_trigger_table FROM pr15_review_trigger_user;
\echo TRIGGER_FINAL_REVOKE :SQLSTATE
DROP USER pr15_review_trigger_user;
\echo TRIGGER_FINAL_DROP :SQLSTATE
SELECT 'TRIGGER_ROLE_AFTER_FINAL_DROP', count(*) FROM pg_roles WHERE rolname = 'pr15_review_trigger_user';
DROP USER pr15_review_trigger_user;
\echo TRIGGER_MISSING_ROLE_CONTROL :SQLSTATE
\set ON_ERROR_STOP on
DROP TABLE pr15_review_trigger_table;
