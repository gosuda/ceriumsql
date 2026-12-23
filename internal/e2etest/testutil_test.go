package e2etest

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"gosuda.org/ceriumsql"
	"gosuda.org/ceriumsql/internal/testclock"
)

var (
	templateOnce sync.Once
	templateDir  string
	templateErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if templateDir != "" {
		_ = os.RemoveAll(templateDir)
	}
	os.Exit(code)
}

func newTestClock() *testclock.Clock {
	return testclock.New()
}

// testDirectory returns a fresh database directory cloned from one bootstrapped
// template, matching the root package's testDirectory harness.
func testDirectory(t testing.TB) string {
	t.Helper()
	templateOnce.Do(func() {
		dir, err := os.MkdirTemp("", "ceriumsql-e2e-template-*")
		if err != nil {
			templateErr = err
			return
		}
		templateDir = dir
		database, err := ceriumsql.Open(context.Background(), ceriumsql.OpenOptions{Directory: dir, Clock: newTestClock()})
		if err != nil {
			templateErr = err
			return
		}
		templateErr = database.Close()
	})
	if templateErr != nil {
		t.Fatalf("bootstrap test template: %v", templateErr)
	}
	directory := t.TempDir()
	if err := os.CopyFS(directory, os.DirFS(templateDir)); err != nil {
		t.Fatalf("clone test template: %v", err)
	}
	return directory
}

func openTestDB(t *testing.T) (*sql.DB, *ceriumsql.Connector) {
	t.Helper()
	connector, err := ceriumsql.OpenConnector(t.Context(), ceriumsql.OpenOptions{
		Directory: testDirectory(t),
		Clock:     newTestClock(),
	})
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close sql.DB: %v", err)
		}
		if err := connector.Close(); err != nil {
			t.Errorf("close connector: %v", err)
		}
	})
	return db, connector
}

func mustConnector(t *testing.T, ctx context.Context) *ceriumsql.Connector {
	t.Helper()
	connector, err := ceriumsql.OpenConnector(ctx, ceriumsql.OpenOptions{
		Directory: testDirectory(t),
		Clock:     newTestClock(),
	})
	if err != nil {
		t.Fatalf("OpenConnector: %v", err)
	}
	t.Cleanup(func() {
		if err := connector.Close(); err != nil {
			t.Errorf("close connector: %v", err)
		}
	})
	return connector
}

func sqlStateOf(err error) string {
	return ceriumsql.SQLState(err)
}

// repoRoot walks upward from the current working directory until go.mod is found.
func repoRoot(t testing.TB) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("no go.mod found above %s", dir)
		}
		dir = parent
	}
}
