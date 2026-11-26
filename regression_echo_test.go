package supersql

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestRegressionEchoPostgres184(t *testing.T) {
	var fixture struct {
		Version int `json:"postgres_version"`
		Cases []struct {
			ID string `json:"id"`
			SQL string `json:"sql"`
			State string `json:"state"`
		} `json:"cases"`
	}
	data, err := os.ReadFile("testdata/postgres184/review/echo-cases.json")
	if err != nil { t.Fatal(err) }
	if err := json.Unmarshal(data, &fixture); err != nil { t.Fatal(err) }
	if fixture.Version != 180004 || len(fixture.Cases) != 15 {
		t.Fatalf("native fixture identity: version=%d cases=%d", fixture.Version, len(fixture.Cases))
	}
	statements := make([]regStatement, len(fixture.Cases))
	for i, test := range fixture.Cases { statements[i] = regStatement{text: test.SQL, kind: regSQL} }
	matches := expectedErrorSet(t, "testdata/postgres184/review", "echo", statements)
	for i, test := range fixture.Cases {
		if want := test.State != "00000"; matches[i] != want {
			t.Errorf("%s: matched rejection=%t, native state=%s", test.ID, matches[i], test.State)
		}
	}
	source, err := os.ReadFile("testdata/postgres184/sql/plpgsql.sql")
	if err != nil { t.Fatal(err) }
	statements, err = splitRegressionSQL(string(source))
	if err != nil { t.Fatal(err) }
	matches = expectedErrorSet(t, "testdata/postgres184", "plpgsql", statements)
	found := false
	for i, statement := range statements {
		if statement.line == 2697 {
			found = true
			if !matches[i] { t.Error("vendored strict_multi_assignment rejection was not recognized") }
		}
	}
	if !found { t.Fatal("vendored strict_multi_assignment fixture missing") }
}

func TestRegressionEchoKeepsLiteralIdentity(t *testing.T) {
	corpus := t.TempDir()
	if err := os.Mkdir(filepath.Join(corpus, "expected"), 0700); err != nil { t.Fatal(err) }
	// These are matcher controls, not PostgreSQL outcome claims. Distinct
	// literal whitespace must not steal an earlier statement's diagnostic.
	output := "SELECT 'a  b';\nERROR: first literal\nSELECT 'a b';\n a b\n"
	if err := os.WriteFile(filepath.Join(corpus, "expected", "identity.out"), []byte(output), 0600); err != nil { t.Fatal(err) }
	got := expectedErrorSet(t, corpus, "identity", []regStatement{{text: "SELECT 'a b'", kind: regSQL}})
	if got[0] { t.Fatal("different quoted literal acquired an earlier ERROR") }
}
