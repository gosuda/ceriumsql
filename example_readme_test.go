package ceriumsql_test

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
