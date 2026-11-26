\set ON_ERROR_STOP on
SELECT version();
CREATE ROLE audit_owner;
CREATE ROLE audit_other;
CREATE SCHEMA audit_origin;
CREATE SCHEMA audit_destination;
GRANT USAGE, CREATE ON SCHEMA audit_origin, audit_destination TO audit_owner, audit_other;
SET SESSION AUTHORIZATION audit_owner;
CREATE OPERATOR audit_origin.@+@ (LEFTARG = int4, RIGHTARG = int4, PROCEDURE = int4pl);
RESET SESSION AUTHORIZATION;
SET SESSION AUTHORIZATION audit_other;
\set ON_ERROR_STOP off
ALTER OPERATOR audit_origin.@+@ (int4, int4) SET SCHEMA audit_destination;
\echo PG_NONOWNER :SQLSTATE
\set ON_ERROR_STOP on
RESET SESSION AUTHORIZATION;
SET SESSION AUTHORIZATION audit_owner;
ALTER OPERATOR audit_origin.@+@ (int4, int4) SET SCHEMA audit_destination;
\echo PG_OWNER :SQLSTATE
RESET SESSION AUTHORIZATION;
