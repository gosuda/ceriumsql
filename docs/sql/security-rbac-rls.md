# Roles, Grants, and Row-Level Security

Roles, grants, ownership, and RLS policies live in the MVCC catalog alongside tables, so they roll back with transactions and land in backups automatically.

In-process connections start as the `supersql` superuser role until you run `SET ROLE`. Over `pgwire`, connections bind to the role matching the login name.

## Roles and grants

Standard role DDL, transitive role grants, `SET ROLE`, and object `GRANT`/`REVOKE` work like Postgres, including `ALL ... IN SCHEMA`, `PUBLIC`, and `WITH GRANT OPTION`.

By default `public` grants `USAGE` to `PUBLIC`, new functions grant `EXECUTE` to `PUBLIC`, and tables, views, and sequences deny non-owners (`42501`) until granted. Ownership transfers use `ALTER ... OWNER TO`. `ALTER DEFAULT PRIVILEGES`, `SET SESSION AUTHORIZATION`, and `DROP/REASSIGN OWNED` aren't implemented yet.

## SECURITY DEFINER routines

Routines marked `SECURITY DEFINER` run with their owner's privileges and restore the caller's role when they return. Trying to run `SET ROLE` or `RESET ROLE` inside a `SECURITY DEFINER` call fails with `0A000`.

<!-- doctest -->
```sql
CREATE ROLE worker;
CREATE TABLE events (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, msg TEXT NOT NULL);

CREATE FUNCTION add_event(m TEXT) RETURNS BIGINT
LANGUAGE sql
SECURITY DEFINER
AS $$
    INSERT INTO events (msg) VALUES (m) RETURNING id;
$$;

BEGIN;
SET LOCAL ROLE worker;
SELECT add_event('ping');
COMMIT;
```

## Row-level security

Turn RLS on with `ALTER TABLE ... ENABLE ROW LEVEL SECURITY`. Table owners skip RLS unless `FORCE ROW LEVEL SECURITY` is set, while `SUPERUSER` and `BYPASSRLS` roles always ignore it. Both permissive and restrictive policies work, and `USING` predicates run inside a security barrier so leaky functions can't run ahead of the filter.

For multi-tenant tables, set a transaction-local GUC like `SET LOCAL app.org = 'kr'` and check it in the policy:

<!-- doctest -->
```sql
CREATE ROLE app_user;

CREATE TABLE notes (
    id INT PRIMARY KEY,
    org TEXT NOT NULL,
    body TEXT NOT NULL
);

INSERT INTO notes VALUES (1, 'kr', 'hello'), (2, 'us', 'world');
GRANT SELECT, INSERT, UPDATE, DELETE ON notes TO app_user;

ALTER TABLE notes ENABLE ROW LEVEL SECURITY;

CREATE POLICY notes_by_org ON notes
    FOR ALL
    TO app_user
    USING (org = current_setting('app.org', true))
    WITH CHECK (org = current_setting('app.org', true));

BEGIN;
SET LOCAL ROLE app_user;
SET LOCAL app.org = 'kr';
SELECT id, body FROM notes; -- returns row 1
COMMIT;
```
