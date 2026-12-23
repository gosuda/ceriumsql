package ceriumsql

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"gosuda.org/ceriumsql/internal/model"
	"gosuda.org/ceriumsql/internal/query/bind"
)

func TestRegressionEchoPostgres184(t *testing.T) {
	var fixture struct {
		Version int    `json:"postgres_version"`
		Source  string `json:"source"`
		Cases   []struct {
			ID    string `json:"id"`
			SQL   string `json:"sql"`
			State string `json:"state"`
		} `json:"cases"`
	}
	data, err := os.ReadFile("testdata/postgres184/review/echo-cases.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != 180004 || len(fixture.Cases) != 15 {
		t.Fatalf("native fixture identity: version=%d cases=%d", fixture.Version, len(fixture.Cases))
	}
	statements := make([]regStatement, len(fixture.Cases))
	for i, test := range fixture.Cases {
		statements[i] = regStatement{text: test.SQL, kind: regSQL}
	}
	matches := expectedErrorSet(t, "testdata/postgres184/review", "echo", statements)
	for i, test := range fixture.Cases {
		if want := test.State != "00000"; matches[i] != want {
			t.Errorf("%s: matched rejection=%t, native state=%s", test.ID, matches[i], test.State)
		}
	}
	// The runtime consumes every statement, including the setup and teardown
	// between repeated SQL. Keep that complete native input as a separate
	// contract from the selected-record diagnostic-copy control above.
	allStatements, err := splitRegressionSQL(fixture.Source)
	if err != nil {
		t.Fatal(err)
	}
	allMatches := expectedErrorSet(t, "testdata/postgres184/review", "echo", allStatements)
	states := make(map[string]string, len(fixture.Cases))
	for _, test := range fixture.Cases {
		states[test.ID] = test.State
	}
	last, count := -1, 0
	for i, statement := range allStatements {
		if statement.kind == regSQL {
			last = i
			continue
		}
		fields := strings.Fields(statement.text)
		if last < 0 || len(fields) < 2 || fields[0] != "\\echo" {
			continue
		}
		state, found := states[fields[1]]
		if !found {
			t.Fatalf("unknown native echo marker %s", fields[1])
		}
		count++
		if allMatches[last] != (state != "00000") {
			t.Errorf("complete native input %s: matched rejection=%t, state=%s", fields[1], allMatches[last], state)
		}
	}
	if count != 15 {
		t.Fatalf("complete native echo covered %d markers, want15", count)
	}
	source, err := os.ReadFile("testdata/postgres184/sql/plpgsql.sql")
	if err != nil {
		t.Fatal(err)
	}
	statements, err = splitRegressionSQL(string(source))
	if err != nil {
		t.Fatal(err)
	}
	matches = expectedErrorSet(t, "testdata/postgres184", "plpgsql", statements)
	found := false
	for i, statement := range statements {
		if statement.line == 2697 {
			found = true
			if !matches[i] {
				t.Error("vendored strict_multi_assignment rejection was not recognized")
			}
		}
	}
	if !found {
		t.Fatal("vendored strict_multi_assignment fixture missing")
	}
}

func TestRegressionEchoKeepsLiteralIdentity(t *testing.T) {
	corpus := t.TempDir()
	if err := os.Mkdir(filepath.Join(corpus, "expected"), 0700); err != nil {
		t.Fatal(err)
	}
	// These are matcher controls, not PostgreSQL outcome claims. Distinct
	// literal whitespace must not steal an earlier statement's diagnostic.
	output := "SELECT 'a  b';\nERROR: first literal\nSELECT 'a b';\n a b\n"
	if err := os.WriteFile(filepath.Join(corpus, "expected", "identity.out"), []byte(output), 0600); err != nil {
		t.Fatal(err)
	}
	got := expectedErrorSet(t, corpus, "identity", []regStatement{{text: "SELECT 'a b'", kind: regSQL}})
	if got[0] {
		t.Fatal("different quoted literal acquired an earlier ERROR")
	}
}

func TestRegressionEchoKeepsEncodingBytes(t *testing.T) {
	corpus := t.TempDir()
	if err := os.Mkdir(filepath.Join(corpus, "expected"), 0700); err != nil {
		t.Fatal(err)
	}
	output := "SELECT '\xe1bc';\nERROR: first encoded literal\nSELECT '\xf1bc';\n encoded result\n"
	if err := os.WriteFile(filepath.Join(corpus, "expected", "encoding.out"), []byte(output), 0600); err != nil {
		t.Fatal(err)
	}
	got := expectedErrorSet(t, corpus, "encoding", []regStatement{{text: "SELECT '\xf1bc'", kind: regSQL}})
	if got[0] {
		t.Fatal("different non-UTF8 bytes acquired an earlier ERROR")
	}
	got = expectedErrorSet(t, corpus, "encoding", []regStatement{{text: "SELECT '\xe1bc'", kind: regSQL}})
	if !got[0] {
		t.Fatal("exact non-UTF8 bytes lost their ERROR")
	}
}

func TestRegressionEchoIgnoresAlignedResults(t *testing.T) {
	// Captured from PostgreSQL18.4 in private native proofs45914618891
	// and45915690117. Result rows and column names can contain complete
	// SQL, while indented echoes and non-result dividers remain executable.
	for _, fixture := range []struct {
		name string
		want []bool
	}{
		{"result-row-echo", []bool{false, true}},
		{"header-echo", []bool{false, true}},
		{"layout-controls", []bool{true, true}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			input, err := os.ReadFile(filepath.Join("testdata/postgres184/review", fixture.name+".sql"))
			if err != nil {
				t.Fatal(err)
			}
			statements, err := splitRegressionSQL(string(input))
			if err != nil {
				t.Fatal(err)
			}
			got := expectedErrorSet(t, "testdata/postgres184/review", fixture.name, statements)
			count := 0
			for i, statement := range statements {
				if statement.kind != regSQL {
					continue
				}
				if count >= len(fixture.want) {
					t.Fatalf("unexpected SQL statement%d", count)
				}
				if got[i] != fixture.want[count] {
					t.Errorf("statement%d: rejection=%t, want%t", count, got[i], fixture.want[count])
				}
				count++
			}
			if count != len(fixture.want) {
				t.Fatalf("native fixture contains%d SQL statements, want%d", count, len(fixture.want))
			}
		})
	}
}

var (
	regFixtureFilename = regexp.MustCompile("(?i)^\\\\set\\s+filename\\s+:abs_srcdir\\s+'/data/([a-z0-9_.-]+)'\\s*$")
	regFixtureCopy     = regexp.MustCompile(`(?is)^(COPY\s+[a-z_][a-z_0-9]*(?:\s*\([^)]*\))?\s+FROM\s+):'filename'(\s*(?:WHERE\s+.+)?\s*;?\s*)$`)
)

func resolveRegressionFixtureCopies(corpus string, statements []regStatement) error {
	filename := ""
	for i := range statements {
		statement := &statements[i]
		text := stripLeadingComments(statement.text)
		if statement.kind == regClientCommand {
			fields := strings.Fields(text)
			if len(fields) >= 2 && fields[0] == "\\set" && fields[1] == "filename" {
				filename = ""
				if match := regFixtureFilename.FindStringSubmatch(text); match != nil {
					filename = filepath.Join(corpus, "data", match[1])
				}
			}
			continue
		}
		if filename == "" || statement.kind != regSQL {
			continue
		}
		match := regFixtureCopy.FindStringSubmatch(text)
		if match == nil {
			continue
		}
		data, err := os.ReadFile(filename)
		if err != nil {
			return fmt.Errorf("fixture COPY at line %d: %w", statement.line, err)
		}
		statement.text = match[1] + "stdin" + match[2]
		statement.data = string(data)
		statement.kind = regCopyIn
	}
	return nil
}

func TestRegressionFixtureCopyUsesOnlyDeclaredLocalData(t *testing.T) {
	corpus := t.TempDir()
	if err := os.Mkdir(filepath.Join(corpus, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corpus, "data", "sample.data"), []byte("7\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	statements, err := splitRegressionSQL("\\set filename :abs_srcdir '/data/sample.data'\nCOPY sample FROM :'filename';\n\\set filename '/other/sample.data'\nCOPY sample FROM :'filename';\n")
	if err != nil {
		t.Fatal(err)
	}
	if err := resolveRegressionFixtureCopies(corpus, statements); err != nil {
		t.Fatal(err)
	}
	if len(statements) != 4 || statements[1].kind != regCopyIn || statements[1].data != "7\n" {
		t.Fatalf("local fixture was not resolved: %+v", statements)
	}
	if statements[3].kind != regSQL || statements[3].data != "" {
		t.Fatalf("an unsupported filename reused the previous fixture: %+v", statements[3])
	}
	if err := os.Remove(filepath.Join(corpus, "data", "sample.data")); err != nil {
		t.Fatal(err)
	}
	missing, err := splitRegressionSQL("\\set filename :abs_srcdir '/data/sample.data'\nCOPY sample FROM :'filename';\n")
	if err != nil {
		t.Fatal(err)
	}
	if err := resolveRegressionFixtureCopies(corpus, missing); err == nil {
		t.Fatal("missing declared fixture must fail")
	}
}

func TestRegressionFixturesAndFourWorkerCursorCapacity(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock(), Parallelism: 4})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			t.Error(err)
		}
	}()
	scope, err := database.newSession(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := scope.close(); err != nil {
			t.Error(err)
		}
	}()
	const corpus = "testdata/postgres184"
	setup, err := os.ReadFile(filepath.Join(corpus, "sql", "test_setup.sql"))
	if err != nil {
		t.Fatal(err)
	}
	statements, err := splitRegressionSQL(string(setup))
	if err != nil {
		t.Fatal(err)
	}
	if err := resolveRegressionFixtureCopies(corpus, statements); err != nil {
		t.Fatal(err)
	}
	unsupported := unsupportedFeatureIDs(t)
	for _, statement := range statements {
		sql := strings.ToLower(stripLeadingComments(statement.text))
		selected := strings.HasPrefix(sql, "create table onek (") ||
			strings.HasPrefix(sql, "create table onek2 as") ||
			strings.HasPrefix(sql, "create table tenk1 (") ||
			strings.HasPrefix(sql, "copy onek from ") ||
			strings.HasPrefix(sql, "copy tenk1 from ")
		if !selected {
			continue
		}
		outcome, state, err := runRegressionStatement(t, database, scope, statement, unsupported)
		if err != nil || outcome != regPass {
			t.Fatalf("setup line %d: outcome=%d state=%s: %v", statement.line, outcome, state, err)
		}
	}
	for table, want := range map[string]int64{"onek": 1000, "onek2": 1000, "tenk1": 10000} {
		result, err := database.execIn(ctx, scope, "SELECT count(*) FROM "+table, 10000)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Rows) != 1 || len(result.Rows[0]) != 1 || result.Rows[0][0].IntVal != want {
			t.Fatalf("%s fixture rows = %+v, want %d", table, result.Rows, want)
		}
	}
	portals, err := os.ReadFile(filepath.Join(corpus, "sql", "portals_p2.sql"))
	if err != nil {
		t.Fatal(err)
	}
	statements, err = splitRegressionSQL(string(portals))
	if err != nil {
		t.Fatal(err)
	}
	wantRows := []int64{50, 51, 52, 53, 54, 55, 56, 57, 58, 59, 60, 50, 60}
	fetched := 0
	for _, statement := range statements {
		result, err := database.execIn(ctx, scope, statement.text, 10000)
		if err != nil {
			t.Fatalf("four-worker portal line %d: state=%s: %v", statement.line, regressionSQLState(err), err)
		}
		if firstSQLWord(statement.text) == "fetch" {
			if fetched >= len(wantRows) || len(result.Rows) != 1 || len(result.Rows[0]) != 16 || result.Rows[0][0].IntVal != wantRows[fetched] {
				t.Fatalf("portal fetch %d: rows=%+v", fetched, result.Rows)
			}
			fetched++
		}
	}
	if fetched != len(wantRows) || scope.txns.Active() {
		t.Fatalf("fetched=%d active=%t, want thirteen closed cursors and a committed transaction", fetched, scope.txns.Active())
	}
	for _, query := range []struct {
		sql   string
		state string
	}{
		{"BEGIN", ""},
		{"DECLARE c CURSOR FOR SELECT unique2/0 FROM tenk1 ORDER BY unique2", ""},
		{"SAVEPOINT two", ""},
		{"FETCH 10 FROM c", "22012"},
		{"ROLLBACK TO SAVEPOINT two", ""},
		{"FETCH 10 FROM c", "55000"},
		{"ROLLBACK TO SAVEPOINT two", ""},
		{"RELEASE SAVEPOINT two", ""},
		{"FETCH 10 FROM c", "55000"},
		{"ROLLBACK", ""},
	} {
		_, err := database.execIn(ctx, scope, query.sql, 10000)
		if got := regressionSQLState(err); got != query.state || (err != nil) != (query.state != "") {
			t.Fatalf("populated cursor %q: state=%q error=%v, want %q", query.sql, got, err, query.state)
		}
	}
}

func TestRegressionScheduleLoadsCopyFixtures(t *testing.T) {
	t.Setenv("CERIUMSQL_REGRESS_FILES", "")
	t.Setenv("CERIUMSQL_REGRESS_DUMP", "")
	t.Setenv("CERIUMSQL_REGRESS_PREAMBLE", "")
	corpus := t.TempDir()
	for _, directory := range []string{"sql", "expected", "data", "baseline"} {
		if err := os.Mkdir(filepath.Join(corpus, directory), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for name, data := range map[string]string{
		"parallel_schedule":    "test: fixture\n",
		"sql/fixture.sql":      "CREATE TABLE fixture (v integer);\n\\set filename :abs_srcdir '/data/fixture.data'\nCOPY fixture FROM :'filename';\nSELECT 10 / v FROM fixture;\n",
		"expected/fixture.out": "CREATE TABLE fixture (v integer);\nCOPY fixture FROM :'filename';\nSELECT 10 / v FROM fixture;\nERROR: division by zero\n",
		"data/fixture.data":    "0\n",
		"baseline/fixture.txt": "1 pass\n2 client\n3 pass\n4 expected_error\n",
	} {
		if err := os.WriteFile(filepath.Join(corpus, name), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	runRegressionSchedule(t, corpus, unsupportedFeatureIDs(t))
}

// An inline \gset ends its query; later transaction control stays SQL.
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

// SQL quoting and comments own their embedded backslashes and newlines.
func TestRegressionPsqlCommandIgnoresSQLLexicalContents(t *testing.T) {
	cases := []struct {
		name, sql string
	}{
		{"ordinary-multiline", "SELECT\n1"},
		{"quoted-string", "SELECT '\\gset\ncontinued'"},
		{"dollar-body", "DO $body$ BEGIN\nRAISE NOTICE '\\gset';\nEND $body$"},
		{"block-comment", "SELECT /* \\gset\nstill a comment */ 1"},
		{"line-comment", "SELECT 1 -- \\gset\n+ 2"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			statements, err := splitRegressionSQL(tc.sql + ";\nCOMMIT;\n")
			if err != nil {
				t.Fatal(err)
			}
			if len(statements) != 2 {
				t.Fatalf("SQL lexical contents changed boundaries: %+v", statements)
			}
			if statements[0].kind != regSQL || statements[0].text != tc.sql || statements[1].kind != regSQL || statements[1].text != "COMMIT" {
				t.Fatalf("SQL lexical contents became client input: %+v", statements)
			}
		})
	}
}

func TestRegressionPsqlPrintBufferStaysClient(t *testing.T) {
	// PostgreSQL18.4 proof45917871139 executes the retained query buffer
	// as rows3,4,5 before the independent SELECT9.
	input, err := os.ReadFile("testdata/postgres184/review/psql-print-buffer.sql")
	if err != nil {
		t.Fatal(err)
	}
	statements, err := splitRegressionSQL(string(input))
	if err != nil {
		t.Fatal(err)
	}
	buffers, sqlUnits := 0, 0
	for _, statement := range statements {
		if statement.kind == regClientCommand && strings.Contains(statement.text, "SELECT 3") &&
			strings.Contains(statement.text, "UNION SELECT 4") && strings.Contains(statement.text, "UNION SELECT 5") {
			buffers++
		}
		if statement.kind == regSQL {
			sqlUnits++
			if statement.text != "SELECT 9 AS after_buffer" {
				t.Errorf("query-buffer fragment became engine SQL: %q", statement.text)
			}
		}
	}
	if buffers != 1 || sqlUnits != 1 {
		t.Fatalf("query-buffer classification: buffers=%d SQL=%d, want1/1", buffers, sqlUnits)
	}
}

func TestRegressionEchoStandaloneSendPostgres184(t *testing.T) {
	var fixture struct {
		Version int    `json:"postgres_version"`
		Source  string `json:"source"`
		Output  string `json:"output"`
		Cases   []struct {
			ID    string `json:"id"`
			State string `json:"state"`
		} `json:"cases"`
	}
	data, err := os.ReadFile("testdata/postgres184/review/standalone-send.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.Version != 180004 || len(fixture.Cases) != 8 {
		t.Fatalf("native send fixture identity: version=%d cases=%d", fixture.Version, len(fixture.Cases))
	}
	corpus := t.TempDir()
	if err := os.Mkdir(filepath.Join(corpus, "expected"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corpus, "expected", "send.out"), []byte(fixture.Output), 0600); err != nil {
		t.Fatal(err)
	}
	statements, err := splitRegressionSQL(fixture.Source)
	if err != nil {
		t.Fatal(err)
	}
	matches := expectedErrorSet(t, corpus, "send", statements)
	states := make(map[string]string, len(fixture.Cases))
	for _, test := range fixture.Cases {
		states[test.ID] = test.State
	}
	last, count := -1, 0
	for i, statement := range statements {
		if statement.kind == regSQL {
			last = i
			continue
		}
		fields := strings.Fields(statement.text)
		if len(fields) != 4 || fields[0] != "\\echo" || fields[1] != "SEND_STATE" {
			continue
		}
		state, found := states[fields[2]]
		if last < 0 || !found {
			t.Fatalf("native send marker lacks its SQL: %q", statement.text)
		}
		if matches[last] != (state != "00000") {
			t.Errorf("%s: matched rejection=%t, native state=%s", fields[2], matches[last], state)
		}
		count++
	}
	if count != len(fixture.Cases) {
		t.Fatalf("native send markers=%d, want%d", count, len(fixture.Cases))
	}
	source, err := os.ReadFile("testdata/postgres184/sql/errors.sql")
	if err != nil {
		t.Fatal(err)
	}
	statements, err = splitRegressionSQL(string(source))
	if err != nil {
		t.Fatal(err)
	}
	matches = expectedErrorSet(t, "testdata/postgres184", "errors", statements)
	found := false
	for i, statement := range statements {
		if statement.line == 285 && statement.kind == regSQL && statement.text == "CREATE TABLE" {
			found = true
			if !matches[i] {
				t.Error("vendored CREATE TABLE followed by standalone send lost its native rejection")
			}
		}
	}
	if !found {
		t.Fatal("vendored standalone send witness is missing")
	}
}

func TestRegressionEchoStandaloneSendBoundaries(t *testing.T) {
	// These are matcher-boundary controls, not additional PostgreSQL claims.
	for _, test := range []struct {
		name   string
		output string
		client string
		want   bool
	}{
		{"physical-line", "SELECT missing_send_probe()\n\\g\nERROR: rejected\n", "\\g", true},
		{"crlf-indent", "SELECT missing_send_probe()\r\n \t\\g \t\r\nERROR: rejected\r\n", "\\g", true},
		{"inline-is-not-standalone", "SELECT missing_send_probe() \\g\nERROR: rejected\n", "\\g", false},
		{"gset-is-not-send", "SELECT missing_send_probe()\n\\gset\nERROR: rejected\n", "\\g", false},
		{"gexec-is-not-send", "SELECT missing_send_probe()\n\\gexec\nERROR: rejected\n", "\\g", false},
		{"g-prefix-is-not-send", "SELECT missing_send_probe()\n\\get\nERROR: rejected\n", "\\g", false},
		{"send-arguments-outside-scope", "SELECT missing_send_probe()\n\\g output.txt\nERROR: rejected\n", "\\g", false},
		{"non-send-source", "SELECT missing_send_probe()\n\\g\nERROR: rejected\n", "\\p", false},
		{"longer-sql-is-not-echo", "SELECT missing_send_probe() + 1\n\\g\nERROR: rejected\n", "\\g", false},
		{"diagnostic-is-not-execution", "LINE 1: SELECT missing_send_probe()\n\\g\nERROR: repeated\n", "\\g", false},
		{"semicolon-remains-valid", "SELECT missing_send_probe();\nERROR: rejected\n", "\\g", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			corpus := t.TempDir()
			if err := os.Mkdir(filepath.Join(corpus, "expected"), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(corpus, "expected", "boundary.out"), []byte(test.output), 0600); err != nil {
				t.Fatal(err)
			}
			statements := []regStatement{
				{text: "SELECT missing_send_probe()", kind: regSQL},
				{text: test.client, kind: regClientCommand},
			}
			got := expectedErrorSet(t, corpus, "boundary", statements)
			if got[0] != test.want || got[1] {
				t.Fatalf("matched SQL/client=%v, want[%t false]", got, test.want)
			}
		})
	}
}

// TestSplitRegressionBackslashClient pins the psql `\;` invariant from
// transactions.sql: backslash-quoted semicolons do not split statements;
// the multi-statement Query is client input, not single-statement SQL.
func TestSplitRegressionBackslashClient(t *testing.T) {
	stmts, err := splitRegressionSQL("SELECT 1\\; SELECT 2\\; SELECT 3;\n")
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if len(stmts) != 1 {
		t.Fatalf("expected 1 statement, got %d: %+v", len(stmts), stmts)
	}
	if stmts[0].kind != regClientCommand {
		t.Fatalf("expected client command, got kind %d text %q", stmts[0].kind, stmts[0].text)
	}
}

// TestSplitRegressionCopyBatchClient pins that psql multi-command COPY
// batches (copyselect.sql: psql handling of COPY in multi-command strings)
// are client input even though they start with COPY: content sniffing for
// COPY must not overwrite the psql multi-statement classification.
func TestSplitRegressionCopyBatchClient(t *testing.T) {
	for _, src := range []string{
		"copy (select 1) to stdout\\; select 1/0;\n",
		"select 0\\; copy test3 from stdin\\; copy test3 from stdin\\; select 1;\n",
	} {
		stmts, err := splitRegressionSQL(src)
		if err != nil {
			t.Fatalf("split: %v", err)
		}
		if len(stmts) != 1 {
			t.Fatalf("expected 1 statement, got %d: %+v", len(stmts), stmts)
		}
		if stmts[0].kind != regClientCommand {
			t.Fatalf("expected client command, got kind %d text %q", stmts[0].kind, stmts[0].text)
		}
	}
}

// TestDependent25P02Cascade pins the session-aware dependent rule: after one
// root failure in a session, later statements failing with 25P02 count as
// dependent, not as their own failures.
func TestDependent25P02Cascade(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{Directory: t.TempDir(), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	scope, err := db.newSession(ctx)
	if err != nil {
		t.Fatalf("session: %v", err)
	}
	defer scope.close()
	if _, err := db.execIn(ctx, scope, `BEGIN;`, 10000); err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := db.execIn(ctx, scope, `SELECT * FROM definitely_missing_table_xyz;`, 10000); err == nil {
		t.Fatalf("expected root failure")
	} else if got := regressionSQLState(err); got != "42P01" {
		t.Fatalf("root state = %q, want 42P01 (%v)", got, err)
	}
	outcome, state, err := runRegressionStatement(t, db, scope, regStatement{text: `SELECT 1;`}, unsupportedFeatureIDs(t))
	if err == nil {
		t.Fatalf("expected cascade failure, got nil")
	}
	if state != "25P02" {
		t.Fatalf("cascade state = %q, want 25P02 (%v)", state, err)
	}
	if outcome != regFailed {
		t.Fatalf("runRegressionStatement outcome = %d, want regFailed (%d)", outcome, regFailed)
	}
	if !dependentCodes[state] {
		t.Fatalf("dependentCodes[%q] = false, want true: cascade must count as dependent", state)
	}
	mapped := mapCascadeToDependent(outcome, state, true)
	if mapped != regDependent {
		t.Fatalf("schedule-mapped outcome = %d, want regDependent (%d)", mapped, regDependent)
	}
}

// TestSplitRegressionPipelineClient pins that mid-line psql backslash
// commands are client input: \bind and \sendpipeline (psql_pipeline.sql),
// \gset (copyencoding.sql, txid.sql, infinite_recurse.sql), and \g / \gx
// (psql.sql) execute in the client, so the engine must never see them.
func TestSplitRegressionPipelineClient(t *testing.T) {
	for _, src := range []string{
		"SELECT $1 \\bind 'val1' \\sendpipeline\n",
		"SELECT $1, $2 \\bind 'val2' 'val3' \\sendpipeline\n",
		"SELECT getdatabaseencoding() <> 'UTF8'\n       AS skip_test \\gset\n",
		"SELECT txid_current() AS committed \\gset COMMIT\n",
		"SELECT 1 as one, 2 as two \\g\n",
		"SELECT 3 as three, 4 as four \\gx\n",
	} {
		stmts, err := splitRegressionSQL(src)
		if err != nil {
			t.Fatalf("split: %v", err)
		}
		if len(stmts) != 1 {
			t.Fatalf("expected 1 statement, got %d: %+v", len(stmts), stmts)
		}
		if stmts[0].kind != regClientCommand {
			t.Fatalf("expected client command, got kind %d text %q", stmts[0].kind, stmts[0].text)
		}
	}
}

// TestSplitRegressionRuleParen pins that semicolons inside CREATE RULE
// bodies do not split statements (rules.sql, copydml.sql): the parenthesized
// action list is one statement.
func TestSplitRegressionRuleParen(t *testing.T) {
	stmts, err := splitRegressionSQL("create rule rtest_sys_upd as on update to rtest_system do also (\n\tupdate rtest_interface set sysname = new.sysname\n\t\twhere sysname = old.sysname;\n\tupdate rtest_admin set sysname = new.sysname\n\t\twhere sysname = old.sysname\n\t);\n")
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if len(stmts) != 1 {
		t.Fatalf("expected 1 statement, got %d: %+v", len(stmts), stmts)
	}
	if stmts[0].kind != regSQL {
		t.Fatalf("expected SQL statement, got kind %d text %q", stmts[0].kind, stmts[0].text)
	}
}

// TestSplitRegressionVarBrace pins that psql :{?var} interpolation checks
// (psql.sql) are client input: definedness tests execute in the client.
func TestSplitRegressionVarBrace(t *testing.T) {
	if !regVarPattern.MatchString("SELECT :{?i} AS i_is_defined") {
		t.Fatalf("var pattern misses :{?i} interpolation")
	}
	if !regVarPattern.MatchString("SELECT NOT :{?no_such_var} AS ok") {
		t.Fatalf("var pattern misses :{?no_such_var} interpolation")
	}
	// JSON object literals contain ":{", which is not psql interpolation
	// (json.sql, sqljson_jsontable.sql): they stay engine SQL.
	if regVarPattern.MatchString("select json_extract_path('{\"f2\":{\"f3\":1}}','f4')") {
		t.Fatalf("var pattern misfires on JSON object literal")
	}
}

// TestSplitRegressionConformingStrings pins that backslash escapes apply
// inside string literals while standard_conforming_strings is off
// (strings.sql): the escaped quote must not end the literal early.
func TestSplitRegressionConformingStrings(t *testing.T) {
	src := "set standard_conforming_strings = off;\nselect 'a\\\\b\\'cd' as f2;\nset standard_conforming_strings = on;\nselect 'a\\b\\'cd' as f2;\n"
	stmts, err := splitRegressionSQL(src)
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if len(stmts) != 4 {
		t.Fatalf("expected 4 statements, got %d: %+v", len(stmts), stmts)
	}
	want := "select 'a\\\\b\\'cd' as f2"
	if stmts[1].text != want {
		t.Fatalf("off literal = %q, want %q", stmts[1].text, want)
	}
}

// TestSplitRegressionStarStarClient pins that '**' query-buffer notes
// (rules.sql) are client input: psql prints them with \p and discards them
// with \r, so the server never sees them.
func TestSplitRegressionStarStarClient(t *testing.T) {
	stmts, err := splitRegressionSQL("select * from rtest_v1;\n** Remember the delete rule\n** DO INSTEAD DELETE\n\\p\n\\r\ndelete from rtest_v1 where b = 12;\n")
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if len(stmts) != 6 {
		t.Fatalf("expected 6 statements, got %d: %+v", len(stmts), stmts)
	}
	for _, s := range stmts[1:5] {
		if s.kind != regClientCommand {
			t.Fatalf("expected client command, got kind %d text %q", s.kind, s.text)
		}
	}
	if stmts[0].kind != regSQL || stmts[5].kind != regSQL {
		t.Fatalf("SQL statements misclassified: %+v", stmts)
	}
}

// TestSplitRegressionClientParen pins that parentheses inside client input
// do not affect statement splitting (psql.sql): the \if test with an
// unbalanced paren is one client blob and the following SELECT stays SQL.
func TestSplitRegressionClientParen(t *testing.T) {
	stmts, err := splitRegressionSQL("select \\if false \\\\ (bogus \\else \\\\ 42 \\endif \\\\ forty_two;\nSELECT 1;\n")
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if len(stmts) != 2 {
		t.Fatalf("expected 2 statements, got %d: %+v", len(stmts), stmts)
	}
	if stmts[0].kind != regClientCommand {
		t.Fatalf("expected client command, got kind %d text %q", stmts[0].kind, stmts[0].text)
	}
	if stmts[1].kind != regSQL || stmts[1].text != "SELECT 1" {
		t.Fatalf("expected trailing SELECT, got kind %d text %q", stmts[1].kind, stmts[1].text)
	}
}

// TestSplitRegressionUEscape pins that U& strings honor UESCAPE (strings.sql):
// with standard_conforming_strings off, the backslash in U&' \” is ordinary
// because UESCAPE '!' replaces it, so the string ends before UESCAPE and the
// following statements stay separate.
func TestSplitRegressionUEscape(t *testing.T) {
	src := "set standard_conforming_strings = off;\nSELECT U&' \\' UESCAPE '!' AS t;\nSELECT 2;\n"
	stmts, err := splitRegressionSQL(src)
	if err != nil {
		t.Fatalf("split: %v", err)
	}
	if len(stmts) != 3 {
		t.Fatalf("expected 3 statements, got %d: %+v", len(stmts), stmts)
	}
	for _, s := range stmts {
		if s.kind != regSQL {
			t.Fatalf("expected SQL statement, got kind %d text %q", s.kind, s.text)
		}
	}
}

func newRegressionReviewSession(t *testing.T) (*Catalog, *sessionScope) {
	t.Helper()
	database, err := Open(t.Context(), OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := database.Close(); err != nil {
			t.Error(err)
		}
	})
	scope, err := database.newSession(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := scope.close(); err != nil {
			t.Error(err)
		}
	})
	return database, scope
}

func TestRegressionFailedHoldableCursorAllowsRecoveredCommit(t *testing.T) {
	database, scope := newRegressionReviewSession(t)
	for _, query := range []struct {
		sql   string
		state string
	}{
		{"CREATE TABLE hold_commit (v integer)", ""},
		{"BEGIN", ""},
		{"INSERT INTO hold_commit VALUES (7)", ""},
		{"DECLARE failed NO SCROLL CURSOR WITH HOLD FOR VALUES (1), (2), (3)", ""},
		{"DECLARE healthy NO SCROLL CURSOR WITH HOLD FOR VALUES (9), (10)", ""},
		{"FETCH 2 FROM failed", ""},
		{"SAVEPOINT saved", ""},
		{"FETCH BACKWARD 1 FROM failed", "55000"},
		{"ROLLBACK TO SAVEPOINT saved", ""},
		{"COMMIT", ""},
	} {
		result, err := database.execIn(t.Context(), scope, query.sql, 10000)
		if got := regressionSQLState(err); got != query.state || (err != nil) != (query.state != "") {
			t.Fatalf("recovered holdable cursor %q: state=%q error=%v, want %q", query.sql, got, err, query.state)
		}
		if query.sql == "FETCH 2 FROM failed" && (len(result.Rows) != 2 || result.Rows[0][0].IntVal != 1 || result.Rows[1][0].IntVal != 2) {
			t.Fatalf("cursor did not advance before its failure: %+v", result.Rows)
		}
	}
	result, err := database.execIn(t.Context(), scope, "SELECT v FROM hold_commit", 10000)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0].IntVal != 7 {
		t.Fatalf("recovered commit lost its insert: rows=%+v error=%v", result.Rows, err)
	}
	if _, err := database.execIn(t.Context(), scope, "FETCH 1 FROM failed", 10000); regressionSQLState(err) != "34000" {
		t.Fatalf("failed cursor survived commit: %v", err)
	}
	result, err = database.execIn(t.Context(), scope, "FETCH ALL FROM healthy", 10000)
	if err != nil || len(result.Rows) != 2 || result.Rows[0][0].IntVal != 9 || result.Rows[1][0].IntVal != 10 {
		t.Fatalf("healthy holdable cursor did not survive: rows=%+v error=%v", result.Rows, err)
	}
}

func TestRegressionHoldableMaterializationFailureStillAbortsCommit(t *testing.T) {
	database, scope := newRegressionReviewSession(t)
	for _, query := range []struct {
		sql   string
		state string
	}{
		{"CREATE TABLE hold_commit (v integer)", ""},
		{"BEGIN", ""},
		{"INSERT INTO hold_commit VALUES (7)", ""},
		{"DECLARE pending CURSOR WITH HOLD FOR SELECT 10/v FROM (VALUES (1), (0)) AS inputs(v)", ""},
		{"COMMIT", "22012"},
	} {
		_, err := database.execIn(t.Context(), scope, query.sql, 10000)
		if got := regressionSQLState(err); got != query.state || (err != nil) != (query.state != "") {
			t.Fatalf("materialization %q: state=%q error=%v, want %q", query.sql, got, err, query.state)
		}
	}
	result, err := database.execIn(t.Context(), scope, "SELECT count(*) FROM hold_commit", 10000)
	if err != nil || len(result.Rows) != 1 || result.Rows[0][0].IntVal != 0 {
		t.Fatalf("materialization failure committed its insert: rows=%+v error=%v", result.Rows, err)
	}
	if _, err := database.execIn(t.Context(), scope, "FETCH 1 FROM pending", 10000); regressionSQLState(err) != "34000" {
		t.Fatalf("unmaterialized cursor survived failed commit: %v", err)
	}
}

func TestRegressionFixtureCopyPreservesColumnsAndFilter(t *testing.T) {
	for _, test := range []struct {
		name    string
		create  string
		copy    string
		selects string
		rows    int
		columns int
	}{
		{
			"filter", "CREATE TABLE fixture (id integer, note text)",
			"COPY fixture FROM :'filename'\nWHERE (id < 2);",
			"SELECT id, note FROM fixture ORDER BY id", 1, 2,
		},
		{
			"columns", "CREATE TABLE fixture (extra integer DEFAULT 99, id integer, note text)",
			"COPY fixture(id, note) FROM :'filename';",
			"SELECT id, note, extra FROM fixture ORDER BY id", 2, 3,
		},
		{
			"columns_and_filter", "CREATE TABLE fixture (extra integer DEFAULT 99, id integer, note text)",
			"COPY fixture(id, note) FROM :'filename' WHERE (id < 2);",
			"SELECT id, note, extra FROM fixture ORDER BY id", 1, 3,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			database, scope := newRegressionReviewSession(t)
			if _, err := database.execIn(t.Context(), scope, test.create, 10000); err != nil {
				t.Fatal(err)
			}
			corpus := t.TempDir()
			if err := os.Mkdir(filepath.Join(corpus, "data"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(corpus, "data", "sample.data"), []byte("1\talpha\n2\tbeta\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			statements, err := splitRegressionSQL("\\set filename :abs_srcdir '/data/sample.data'\n" + test.copy + "\n")
			if err != nil {
				t.Fatal(err)
			}
			if err := resolveRegressionFixtureCopies(corpus, statements); err != nil {
				t.Fatal(err)
			}
			if len(statements) != 2 || statements[1].kind != regCopyIn {
				t.Fatalf("fixture COPY was not resolved: %+v", statements)
			}
			if got, want := statements[1].text, strings.TrimSuffix(strings.Replace(test.copy, ":'filename'", "stdin", 1), ";"); got != want {
				t.Fatalf("COPY syntax changed: got %q, want %q", got, want)
			}
			outcome, state, err := runRegressionStatement(t, database, scope, statements[1], unsupportedFeatureIDs(t))
			if err != nil || outcome != regPass {
				t.Fatalf("COPY did not execute: outcome=%d state=%s error=%v", outcome, state, err)
			}
			result, err := database.execIn(t.Context(), scope, test.selects, 10000)
			if err != nil || len(result.Rows) != test.rows {
				t.Fatalf("COPY result: rows=%+v error=%v, want %d rows", result.Rows, err, test.rows)
			}
			for i, row := range result.Rows {
				if len(row) != test.columns || row[0].IntVal != int64(i+1) || (test.columns == 3 && row[2].IntVal != 99) {
					t.Fatalf("COPY row %d: %+v", i, row)
				}
			}
		})
	}
}

func TestCIFixExpectedErrorTrailingComments(t *testing.T) {
	source := strings.Join([]string{
		"SELECT 1; -- should work",
		"SELECT 2; -- should fail",
		"SELECT 3;",
	}, "\n")
	stmts, err := splitRegressionSQL(source)
	if err != nil {
		t.Fatalf("splitRegressionSQL: %v", err)
	}
	if len(stmts) != 3 {
		t.Fatalf("got %d statements, want 3", len(stmts))
	}
	if strings.Contains(stmts[1].text, "should work") {
		t.Fatalf("trailing comment bled onto next statement: %q", stmts[1].text)
	}
	if strings.Contains(stmts[2].text, "should fail") {
		t.Fatalf("trailing comment bled onto third statement: %q", stmts[2].text)
	}

	out := strings.Join([]string{
		"SELECT 1; -- should work",
		" ?column? ",
		"----------",
		"        1",
		"(1 row)",
		"",
		"SELECT 2; -- should fail",
		"ERROR:  boom",
		"SELECT 3;",
		" ?column? ",
		"----------",
		"        3",
		"(1 row)",
	}, "\n")
	corpus := t.TempDir()
	if err := os.Mkdir(filepath.Join(corpus, "expected"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(corpus, "expected", "trailing.out"), []byte(out), 0600); err != nil {
		t.Fatal(err)
	}
	got := expectedErrorSet(t, corpus, "trailing", stmts)
	for i, want := range []bool{false, true, false} {
		if got[i] != want {
			t.Errorf("statement %d expected error = %v, want %v", i, got[i], want)
		}
	}
}

func TestCIFixDomainAndCompositeAlterPreserveCatalog(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{Directory: t.TempDir(), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	// 1. Altering a composite type referenced by a domain must fail cleanly with
	// 2BP01 instead of mutating the composite version and bricking subsequent DDL.
	for _, sql := range []string{
		`CREATE TYPE comptype AS (r float8, i float8)`,
		`CREATE DOMAIN dcomptype AS comptype`,
		`ALTER DOMAIN dcomptype ADD CONSTRAINT c1 CHECK ((value).r > 0)`,
	} {
		if _, err := db.exec(ctx, sql, 0); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if _, err := db.exec(ctx, `ALTER TYPE comptype ALTER ATTRIBUTE r TYPE varchar`, 0); sqlStateOf(err) != "2BP01" {
		t.Fatalf("ALTER TYPE on composite used by domain: got sqlstate %q (%v), want 2BP01", sqlStateOf(err), err)
	}
	if _, err := db.exec(ctx, `DROP TYPE comptype CASCADE`, 0); err != nil {
		t.Fatalf("catalog bricked after rejected ALTER TYPE: %v", err)
	}

	// 2. Adding a constraint to a base domain must not invalidate a child domain's
	// CHECK constraint or brick subsequent statements.
	for _, sql := range []string{
		`CREATE DOMAIN posint AS int CHECK (value >= 0)`,
		`CREATE DOMAIN posint2 AS posint CHECK (value % 2 = 0)`,
		`CREATE TABLE ddtest2 (f1 posint2)`,
		`INSERT INTO ddtest2 VALUES (2)`,
		`ALTER DOMAIN posint ADD CONSTRAINT c2 CHECK (value > 0)`,
		`DROP TABLE ddtest2`,
		`DROP DOMAIN posint CASCADE`,
	} {
		if _, err := db.exec(ctx, sql, 0); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
}

func TestCIFixSQLCompatAndFeatureIDTags(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{Directory: t.TempDir(), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	}()

	// 1. json_populate_record / jsonb_populate_record with anonymous ROW(1,2).
	for _, sql := range []string{
		`SELECT json_populate_record(row(1,2), '{"f1": 0, "f2": 1}')`,
		`SELECT jsonb_populate_record(row(1,2), '{"f1": 0, "f2": 1}')`,
		`SELECT json_populate_recordset(row(1,2), '[{"f1": 0, "f2": 1}]')`,
		`SELECT jsonb_populate_recordset(row(1,2), '[]')`,
	} {
		if _, err := db.exec(ctx, sql, 0); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}

	// 2. Single-row INSERT ... VALUES with SRF.
	if _, err := db.exec(ctx, `CREATE TABLE srf_vals (id int, label text)`, 0); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.exec(ctx, `INSERT INTO srf_vals VALUES (generate_series(1, 3), 'ok')`, 0); err != nil {
		t.Fatalf("INSERT VALUES SRF: %v", err)
	}
	res, err := db.exec(ctx, `SELECT count(*) FROM srf_vals`, 0)
	if err != nil {
		t.Fatalf("SELECT count: %v", err)
	}
	if len(res.Rows) != 1 || res.Rows[0][0].IntVal != 3 {
		t.Fatalf("expected 3 rows inserted via VALUES SRF, got %+v", res.Rows)
	}

	// 3. jsonpath timestamptz -> timetz without _tz().
	if _, err := db.exec(ctx, `SELECT jsonb_path_query('"2023-08-15 12:34:56 +05:30"', '$.time_tz()')`, 0); err != nil {
		t.Fatalf("jsonb_path_query time_tz: %v", err)
	}

	// 4. Standalone DROP CONSTRAINT ... CASCADE.
	for _, sql := range []string{
		`CREATE TABLE cdrop (a int CONSTRAINT cdrop_chk CHECK (a > 0))`,
		`ALTER TABLE cdrop DROP CONSTRAINT cdrop_chk CASCADE`,
	} {
		if _, err := db.exec(ctx, sql, 0); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}

	// 5. Intentional 0A000 rejections must carry their manifest FeatureID.
	if _, err := db.exec(ctx, `CREATE TABLE gin_t (a int[], b int[], j jsonb, n name)`, 0); err != nil {
		t.Fatalf("CREATE TABLE gin_t: %v", err)
	}
	for _, tc := range []struct {
		sql       string
		featureID bind.FeatureID
	}{
		{`CREATE INDEX ON gin_t USING gin (a, b)`, bind.NonBtreeIndexes},
		{`CREATE INDEX ON gin_t USING gin ((j->'k'))`, bind.NonBtreeIndexes},
		{`CREATE INDEX ON gin_t USING btree (n name_ops)`, bind.NonBtreeIndexes},
		{`SELECT pg_clear_relation_stats('public', 'gin_t')`, bind.PhysicalMaintenance},
		{`CREATE TEXT SEARCH CONFIGURATION custom_cfg (PARSER = custom_prs)`, bind.ExternalCode},
	} {
		_, err := db.exec(ctx, tc.sql, 0)
		var typed *model.Error
		if !errors.As(err, &typed) || typed.Code != "0A000" || typed.FeatureID != string(tc.featureID) {
			t.Fatalf("%s: got err=%v, want SQLSTATE 0A000 FeatureID=%q", tc.sql, err, tc.featureID)
		}
	}
}
