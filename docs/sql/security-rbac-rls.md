# Roles, Grants, and Row-Level Security

Embedded connections open as the `supersql` superuser, which skips privilege checks and RLS. If you want least-privilege enforcement in-process, switch roles with `SET ROLE` (or `SET LOCAL ROLE` inside a transaction). Over `pgwire`, a connection starts as the role matching its login name.

Roles, grants, and RLS policies are stored in the MVCC catalog alongside tables, so `CREATE ROLE` or `GRANT` inside an aborted transaction rolls back too.

## Roles and grants

Standard Postgres role DDL, transitive memberships, `ALTER ... OWNER TO`, and object `GRANT`/`REVOKE` work here (including `ALL ... IN SCHEMA` and `WITH GRANT OPTION`).

Default privileges also follow Postgres: `PUBLIC` has `USAGE` on `public` and `EXECUTE` on newly created functions, while tables, views, and sequences deny non-owners until you grant access.

We haven't implemented `ALTER DEFAULT PRIVILEGES`, `SET SESSION AUTHORIZATION`, or `DROP OWNED` / `REASSIGN OWNED` yet.

## SECURITY DEFINER

A `SECURITY DEFINER` function runs with its owner's privileges and restores the caller's role when it returns. You can't run `SET ROLE` or `RESET ROLE` inside one.

<!-- doctest -->
```sql
CREATE ROLE readonly_app;
CREATE TABLE access_log (
  id BIGSERIAL PRIMARY KEY,
  path TEXT NOT NULL
);

CREATE FUNCTION record_hit(p TEXT) RETURNS BIGINT
LANGUAGE sql SECURITY DEFINER AS $$
  INSERT INTO access_log (path) VALUES (p) RETURNING id;
$$;

SET ROLE readonly_app;
SELECT record_hit('/v1/health');
RESET ROLE;
```

## Row-level security

Turn RLS on per table with `ALTER TABLE ... ENABLE ROW LEVEL SECURITY`. Table owners bypass RLS unless you also set `FORCE ROW LEVEL SECURITY`, and `SUPERUSER` or `BYPASSRLS` roles always bypass it. Both permissive and restrictive policies work, and `USING` predicates run behind a security barrier so leaky functions can't see rows the policy filters out.

For multi-tenant tables, pass the tenant ID in a transaction-local GUC. Using `current_setting(..., true)` returns `NULL` when the GUC isn't set, so missing GUCs fail closed:

<!-- doctest -->
```sql
CREATE ROLE tenant_rw;
CREATE TABLE orders (
  id INT PRIMARY KEY,
  tenant TEXT NOT NULL,
  total_cents INT NOT NULL
);

INSERT INTO orders VALUES (1, 't1', 4500), (2, 't2', 12000), (3, 't1', 900);
GRANT SELECT, INSERT, UPDATE, DELETE ON orders TO tenant_rw;

ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
CREATE POLICY orders_tenant ON orders
  FOR ALL TO tenant_rw
  USING (tenant = current_setting('app.tenant', true))
  WITH CHECK (tenant = current_setting('app.tenant', true));

BEGIN;
SET LOCAL ROLE tenant_rw;
SET LOCAL app.tenant = 't1';
SELECT id, total_cents FROM orders;
COMMIT;
```
