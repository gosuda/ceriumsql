# Go Drivers, pgx, pgwire, and ORMs

You can talk to CeriumSQL through `database/sql` (`gosuda.org/ceriumsql`), an in-process `pgx/v5` pool (`gosuda.org/ceriumsql/pgx`), or an optional Postgres v3 TCP server (`gosuda.org/ceriumsql/pgwire`). All three are pure Go (`CGO_ENABLED=0`).

For Go services, use `database/sql` or `ceriumsql/pgx` to stay in-process with no sockets. Turn on `pgwire` when you want `psql` access or need to connect an ORM like GORM, Ent, or Bun.

## `database/sql`

Pass a connector from `OpenConnector` to `sql.OpenDB`. Calling `sql.Open("ceriumsql", ...)` returns an error because `OpenOptions.Clock` doesn't fit in a DSN string. Closing `db` closes the connector and catalog as well.

```go
opts := ceriumsql.OpenOptions{
	Directory: dir,
	Clock:     localclock.New(),
}

connector, err := ceriumsql.OpenConnector(ctx, opts)
if err != nil {
	return err
}

db := sql.OpenDB(connector)
defer db.Close()
```

`sqlc` works straight on `*sql.DB`, and `sqlx` wraps it with `sqlx.NewDb(db, "postgres")`. To check Postgres SQLSTATE codes, unwrap `*ceriumsql.Error`:

```go
var sqlErr *ceriumsql.Error
if errors.As(err, &sqlErr) && sqlErr.Code == "23505" {
	return ErrConflict
}
```

## In-process `ceriumsql/pgx`

If your code already uses `pgxpool`, `gosuda.org/ceriumsql/pgx` implements the standard pool API in-process, including `SendBatch`, `CopyFrom`, named args, and `WaitForNotification`.

```go
pool, err := pgx.OpenPool(ctx, opts)
if err != nil {
	return err
}
defer pool.Close()

var total int
if err := pool.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&total); err != nil {
	return err
}
```

For `LISTEN`/`NOTIFY`, acquire a dedicated connection from the pool:

```go
conn, err := pool.Acquire(ctx)
if err != nil {
	return err
}
defer conn.Release()

if _, err := conn.Exec(ctx, `LISTEN events`); err != nil {
	return err
}

notif, err := conn.WaitForNotification(ctx)
if err != nil {
	return err
}
log.Printf("%s: %s", notif.Channel, notif.Payload)
```

## `pgwire` TCP listener and ORMs

`pgwire.NewServerFromCatalog` serves an open `*ceriumsql.Catalog` over Postgres v3 TCP.

```go
cat, err := ceriumsql.Open(ctx, opts)
if err != nil {
	return err
}
defer cat.Close()

srv, err := pgwire.NewServerFromCatalog(cat, pgwire.Config{
	AuthFunc: func(ctx context.Context, user, database, password string) error {
		if !verifyPassword(user, password) {
			return errors.New("invalid credentials")
		}
		return nil
	},
	MaxConnections: 64,
	IdleTimeout:    5 * time.Minute,
})
if err != nil {
	return err
}
defer srv.Close()

if err := srv.ListenAndServe(ctx, "127.0.0.1:5432"); err != nil {
	return err
}
```

On localhost with `TLSConfig` nil, connect with `sslmode=disable`:

```sh
psql "postgres://app:pass@127.0.0.1:5432/postgres?sslmode=disable"
```

```go
dsn := "host=127.0.0.1 port=5432 user=app password=pass dbname=postgres sslmode=disable"
gdb, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
```

If you bind outside `127.0.0.1`, set `pgwire.Config.TLSConfig` and connect with `sslmode=require` or `verify-full`.

Most ORMs start `READ COMMITTED` transactions by default. That works out of the box because `ceriumsql.compat_isolation` starts `'on'` and upgrades them to `SERIALIZABLE`. If an ORM migrator emits `TABLESPACE`, `CREATE EXTENSION`, `VACUUM`, or `GiST`/`Hash` indexes, those fail with `0A000`.
