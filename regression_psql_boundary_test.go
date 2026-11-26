package supersql

import (
	"os"
	"strings"
	"testing"
)

// A client command consumes its own line; later transaction control stays SQL.
func TestRegressionPsqlCommandKeepsFollowingTransaction(t *testing.T) {
	for _, ending := range []string{"\n", "\r\n"} {
		for _, command := range []string{"COMMIT", "ROLLBACK"} {
			for _, suffix := range []string{"", " marker_"} {
				source := strings.Join([]string{"BEGIN;", "SELECT 1 AS marker " + "\\" + "gset" + suffix, command + ";", "SELECT 2;", ""}, ending)
				statements, err := splitRegressionSQL(source)
				if err != nil {
					t.Fatal(err)
				}
				for _, statement := range statements {
					t.Logf("split kind=%d line=%d text=%q", statement.kind, statement.line, statement.text)
				}
				if len(statements) != 4 {
					t.Errorf("standalone transaction command %s was absorbed: got %d statements, want 4: %+v", command, len(statements), statements)
					continue
				}
				if statements[1].kind != regClientCommand || statements[2].kind != regSQL || statements[2].text != command || statements[2].line != 3 || statements[3].text != "SELECT 2" {
					t.Errorf("standalone transaction boundary: %+v", statements)
				}
			}
		}
	}
	source, err := os.ReadFile("testdata/postgres184/sql/txid.sql")
	if err != nil {
		t.Fatal(err)
	}
	statements, err := splitRegressionSQL(string(source))
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int]string{}
	for _, statement := range statements {
		if statement.kind == regSQL {
			word := firstSQLWord(statement.text)
			if word == "commit" || word == "rollback" {
				seen[statement.line] = word
			}
		}
	}
	for i, line := range strings.Split(string(source), "\n") {
		text := strings.TrimSpace(line)
		if text == "COMMIT;" || text == "ROLLBACK;" {
			if seen[i+1] != strings.ToLower(strings.TrimSuffix(text, ";")) {
				t.Errorf("standalone transaction command in original txid.sql line%d missing: %s (%v)", i+1, text, seen)
			}
		}
	}
	t.Logf("original txid transaction boundaries: %v", seen)
}
