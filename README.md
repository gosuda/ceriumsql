# CeriumSQL

CeriumSQL is an embedded PostgreSQL 18 database written in pure Go (`CGO_ENABLED=0`). Transactions default to serializable isolation and read timestamps from an explicit `clock.Clock` passed when opening the database, using `clock/local` for a single process or `clock/gstime` with an external clock. Because opening a database requires a clock, there is no `sql.Open` DSN driver.

## Install

Requires Go 1.27+. The repository is private for now, so configure GitHub credentials and `GOPRIVATE`:

```sh
GOPRIVATE=gosuda.org/ceriumsql go get gosuda.org/ceriumsql@<commit-sha>
```

Inside `gosuda/0` the root `go.work` picks this up locally.

## Usage

Open a `Connector` with `OpenConnector` and pass it to `sql.OpenDB`:

<!-- docgen:begin readme-example -->

```go

import (
	"context"
	"database/sql"
	"fmt"
	"io"

	ceriumsql "gosuda.org/ceriumsql"
	localclock "gosuda.org/ceriumsql/clock/local"
)

func runReadme(ctx context.Context, dir string, out io.Writer) error {
	connector, err := ceriumsql.OpenConnector(ctx, ceriumsql.OpenOptions{
		Directory: dir,
		Clock:     localclock.New(),
	})
	if err != nil {
		return err
	}
	db := sql.OpenDB(connector)
	defer db.Close()

	if _, err := db.ExecContext(ctx, "CREATE TABLE accounts (id INT PRIMARY KEY, name VARCHAR, balance INT)"); err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, "CREATE INDEX idx_acc_name ON accounts(name)"); err != nil {
		return err
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO accounts (id, name, balance) VALUES (1, 'Alice', 50000), (2, 'Bob', 85000)"); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}

	rows, err := db.QueryContext(ctx, "SELECT id, name, balance FROM accounts WHERE name = 'Alice'")
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, balance int64
		var name string
		if err := rows.Scan(&id, &name, &balance); err != nil {
			return err
		}
		fmt.Fprintf(out, "Account: %d | %s | %d\n", id, name, balance)
	}
	return rows.Err()
}
```

<!-- docgen:end readme-example -->

Besides `database/sql`, the module ships `gosuda.org/ceriumsql/pgx` (an in-process `pgx/v5`-compatible pool) and `gosuda.org/ceriumsql/pgwire` (a Postgres v3 TCP listener for `psql` or ORMs).

## Compatibility

We run the PostgreSQL 18 regression suite and differential tests against real Postgres in CI. Single-database SQL and PL/pgSQL generally work, and unsupported features fail with SQLSTATE `0A000`.

Out of scope for an embedded engine:

- Multi-process access, clustering, `pg_hba.conf`, `CREATE DATABASE`, `TABLESPACE`
- `ctid`, `xmin`, `VACUUM`, `CLUSTER`
- Indexes other than B-tree and GIN
- C extensions, host filesystem functions, XML

See [docs/sql/pg18-differences.md](docs/sql/pg18-differences.md) and [docs/reference/sql-compatibility.md](docs/reference/sql-compatibility.md) for the full list.

## Docs

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- [docs/sql/](docs/sql/README.md)
- [docs/guides/](docs/guides/)
- [docs/reference/](docs/reference/)

## Testing

```sh
CGO_ENABLED=0 go build ./...
go test -short -count=1 ./...
go run ./internal/tools/docgen -check
go run ./internal/tools/licensecheck
```

## License

BSD-3-Clause. See [LICENSE](LICENSE).
