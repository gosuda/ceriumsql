# SQL Reference

CeriumSQL speaks the Postgres 18 SQL and PL/pgSQL dialect. Most day-to-day Postgres queries, DDL, indexes, roles, RLS, and PL/pgSQL work as expected, except that writes are always `SERIALIZABLE` and server/heap-only commands (`CREATE DATABASE`, `VACUUM`, `TABLESPACE`, `CREATE EXTENSION`, etc.) return `0A000`.

- [PostgreSQL 18 differences and extensions](pg18-differences.md)
- [Queries and DML](queries-and-dml.md)
- [DDL and indexes](ddl-and-indexes.md)
- [Security, RBAC, and RLS](security-rbac-rls.md)
- [PL/pgSQL and triggers](plpgsql-and-triggers.md)
- [Data types and ICU collations](collations-and-types.md)
- [Transactions, LISTEN/NOTIFY, EXPLAIN, and GUCs](transactions-notify.md)

The SQL blocks in these files are executed as doctests in `go test ./internal/e2etest -run TestDocsSQLExamples`.

Generated references live in `../reference/`:

- [SQL compatibility matrix](../reference/sql-compatibility.md)
- [Built-in functions](../reference/functions.md)
- [SQLSTATE codes](../reference/sqlstates.md)
