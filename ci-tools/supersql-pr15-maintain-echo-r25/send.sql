\set VERBOSITY terse
CREATE TABLE
\g
\echo SEND_STATE syntax-send :SQLSTATE
SELECT 1 AS ok
\g
\echo SEND_STATE success-send :SQLSTATE
SELECT 1 / 0
\g
\echo SEND_STATE divide-send :SQLSTATE
SELECT '\g' AS literal
\g
\echo SEND_STATE quoted-send :SQLSTATE
SELECT $tag$x
\g
y$tag$ AS literal
\g
\echo SEND_STATE dollar-send :SQLSTATE
SELECT 2 -- \g in a SQL comment
\g
\echo SEND_STATE comment-send :SQLSTATE
SELECT missing_send_probe()
\g
\echo SEND_STATE missing-send :SQLSTATE
SELECT 3;
\echo SEND_STATE ordinary-semicolon :SQLSTATE
