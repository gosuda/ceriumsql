\set ON_ERROR_STOP on
SELECT 'VERSION', current_setting('server_version_num');
CREATE USER pr15_review_dep_user;
CREATE TABLE pr15_review_dep_table(f1 integer);
GRANT ALL ON TABLE pr15_review_dep_table TO pr15_review_dep_user;
\set ON_ERROR_STOP off
DROP USER pr15_review_dep_user;
\echo DEP_FIRST_DROP :SQLSTATE
SELECT 'DEP_ROLE_AFTER_FIRST_DROP', count(*) FROM pg_roles WHERE rolname = 'pr15_review_dep_user';
REVOKE SELECT, INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, MAINTAIN ON pr15_review_dep_table FROM pr15_review_dep_user;
\echo DEP_PARTIAL_REVOKE :SQLSTATE
DROP USER pr15_review_dep_user;
\echo DEP_DROP_WITH_TRIGGER :SQLSTATE
SELECT 'DEP_ROLE_AFTER_SECOND_DROP', count(*) FROM pg_roles WHERE rolname = 'pr15_review_dep_user';
REVOKE TRIGGER ON pr15_review_dep_table FROM pr15_review_dep_user;
\echo DEP_FINAL_REVOKE :SQLSTATE
DROP USER pr15_review_dep_user;
\echo DEP_FINAL_DROP :SQLSTATE
SELECT 'DEP_ROLE_AFTER_FINAL_DROP', count(*) FROM pg_roles WHERE rolname = 'pr15_review_dep_user';
DROP USER pr15_review_dep_user;
\echo DEP_MISSING_ROLE_CONTROL :SQLSTATE
\set ON_ERROR_STOP on
DROP TABLE pr15_review_dep_table;
