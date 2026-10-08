package supersql

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gosuda/supersql-alpha/internal/model"
)

// TestPostgres18OfficialRegression executes the vendored PostgreSQL regression
// schedules through the public Catalog API and reports each statement's
// outcome: executed, intentionally unsupported (SQLSTATE 0A000 carrying an
// embedded_pg18 exclusion id), dependent on an earlier excluded fixture in the
// same file, a psql client command, or failed. Error outcomes include the
// corpus's intentional negative tests; this gate reports the classification,
// it does not diff psql-formatted expected output.
//
// The run is opt-in because it is long: NEOSEPIA_POSTGRES_REGRESS=1 enables it.
// testdata/postgres is the REL_18_STABLE auxiliary corpus; testdata/postgres184
// is the pinned PostgreSQL 18.4 reference corpus.
func TestPostgres18OfficialRegression(t *testing.T) {
	if os.Getenv("NEOSEPIA_POSTGRES_REGRESS") != "1" {
		t.Skip("set NEOSEPIA_POSTGRES_REGRESS=1 to run the vendored PostgreSQL regression schedule")
	}
	unsupported := unsupportedFeatureIDs(t)
	for _, corpus := range []string{"testdata/postgres", "testdata/postgres184"} {
		corpus := corpus
		t.Run(filepath.Base(corpus), func(t *testing.T) {
			runRegressionSchedule(t, corpus, unsupported)
		})
	}
}

// TestExpectedErrorSet checks the expected-outcome extraction against the
// int4 fixture, whose negative tests the reference file marks with ERROR:.
func TestExpectedErrorSet(t *testing.T) {
	source, err := os.ReadFile("testdata/postgres/sql/int4.sql")
	if err != nil {
		t.Skip("regression corpus not present")
	}
	statements, err := splitRegressionSQL(string(source))
	if err != nil {
		t.Fatal(err)
	}
	expected := expectedErrorSet(t, "testdata/postgres", "int4", statements)
	marked := 0
	for i, stmt := range statements {
		if expected[i] {
			marked++
		}
		if strings.Contains(stmt.text, `'34.5'`) && !expected[i] {
			t.Fatalf("known expected-error statement not marked: %q", stmt.text)
		}
		if strings.Contains(stmt.text, `pg_input_is_valid`) && expected[i] {
			t.Fatalf("successful statement marked expected-error: %q", stmt.text)
		}
	}
	if marked < 8 {
		t.Fatalf("expected-error statements marked=%d, want at least 8", marked)
	}
}

// regressionOutcome buckets one scheduled statement.
type regressionOutcome int

const (
	regPass regressionOutcome = iota
	regUnsupported
	regDependent
	regClient
	regExpectedError
	regUnexpectedSuccess
	regFailed
)

type regressionCounts [7]int

func (c *regressionCounts) add(o regressionOutcome) { c[o]++ }

func (c regressionCounts) total() int {
	total := 0
	for _, n := range c {
		total += n
	}
	return total
}

// dependentCodes are undefined-object or missing-fixture SQLSTATEs: after a
// statement in a file fails or is excluded, later statements failing this way
// are presumed to depend on the fixture that statement would have produced.
var dependentCodes = map[string]bool{
	"42P01": true, // undefined_table
	"42703": true, // undefined_column
	"42704": true, // undefined_object
	"42883": true, // undefined_function
	"3F000": true, // invalid_schema_name
	"42846": true, // cannot_coerce
	"42723": true, // duplicate_function
	"42P06": true, // duplicate_schema
	"42710": true, // duplicate_object
}

func unsupportedFeatureIDs(t *testing.T) map[string]bool {
	t.Helper()
	manifest, err := os.ReadFile("testdata/postgres/embedded_features.json")
	if err != nil {
		t.Fatalf("read exclusion manifest: %v", err)
	}
	var features struct {
		Features []struct {
			ID          string `json:"id"`
			Disposition string `json:"disposition"`
		} `json:"features"`
	}
	if err := json.Unmarshal(manifest, &features); err != nil {
		t.Fatalf("parse exclusion manifest: %v", err)
	}
	unsupported := make(map[string]bool)
	for _, feature := range features.Features {
		if feature.Disposition == "unsupported" {
			unsupported[feature.ID] = true
		}
	}
	return unsupported
}

func runRegressionSchedule(t *testing.T, corpus string, unsupported map[string]bool) {
	schedule, err := os.ReadFile(filepath.Join(corpus, "parallel_schedule"))
	if err != nil {
		t.Fatalf("read schedule: %v", err)
	}
	var files []string
	seen := make(map[string]bool)
	for _, line := range strings.Split(string(schedule), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "test:") {
			continue
		}
		for _, name := range strings.Fields(line[len("test:"):]) {
			if !seen[name] {
				seen[name] = true
				files = append(files, name)
			}
		}
	}
	if len(files) == 0 {
		t.Fatalf("%s: schedule lists no tests", corpus)
	}

	database, err := Open(t.Context(), OpenOptions{Directory: t.TempDir(), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	var totals regressionCounts
	byState := make(map[string]int)
	unsupportedLeaks := 0
	for _, name := range files {
		source, err := os.ReadFile(filepath.Join(corpus, "sql", name+".sql"))
		if err != nil {
			t.Errorf("%s: read sql file: %v", name, err)
			continue
		}
		statements, err := splitRegressionSQL(string(source))
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		expected := expectedErrorSet(t, corpus, name, statements)
		var counts regressionCounts
		broken := false
		for i, statement := range statements {
			outcome, state := runRegressionStatement(t, database, statement, unsupported)
			if state != "" {
				byState[state]++
			}
			switch {
			case outcome == regUnsupported, outcome == regClient:
				// Manifest exclusions and client commands stand on their own.
			case outcome == regPass && expected[i]:
				// The reference run rejected this statement but we executed
				// it: a negative test silently accepted is a correctness
				// divergence, not a pass.
				outcome = regUnexpectedSuccess
			case outcome == regFailed && expected[i]:
				outcome = regExpectedError
			}
			if outcome == regFailed && state == "0A000" {
				unsupportedLeaks++
			}
			if outcome == regFailed && broken && dependentCodes[state] {
				outcome = regDependent
			}
			counts.add(outcome)
			if outcome == regFailed || outcome == regUnsupported || outcome == regExpectedError {
				broken = true
			}
		}
		for i := range totals {
			totals[i] += counts[i]
		}
		t.Logf("%s/%s: statements=%d pass=%d expected_error=%d unsupported=%d dependent=%d client=%d unexpected_success=%d failed=%d",
			corpus, name, counts.total(), counts[regPass], counts[regExpectedError], counts[regUnsupported],
			counts[regDependent], counts[regClient], counts[regUnexpectedSuccess], counts[regFailed])
	}
	t.Logf("%s totals: statements=%d pass=%d expected_error=%d unsupported=%d dependent=%d client=%d unexpected_success=%d failed=%d",
		corpus, totals.total(), totals[regPass], totals[regExpectedError], totals[regUnsupported],
		totals[regDependent], totals[regClient], totals[regUnexpectedSuccess], totals[regFailed])
	var states []string
	for state := range byState {
		states = append(states, state)
	}
	sort.Strings(states)
	for _, state := range states {
		t.Logf("%s SQLSTATE %s: %d", corpus, state, byState[state])
	}
	if totals[regPass] == 0 {
		t.Fatalf("%s: no statement executed successfully; harness is broken", corpus)
	}
	if unsupportedLeaks > 0 {
		t.Errorf("%s: %d statements rejected 0A000 without a manifest exclusion id", corpus, unsupportedLeaks)
	}
}

// regStatement is one scheduled unit: a SQL statement, a psql client command,
// or a COPY statement whose stdin data/stdout stream is caller-owned.
type regStatement struct {
	text string
	data string // COPY FROM stdin payload, without the \. terminator
	kind regressionKind
	line int
}

type regressionKind int

const (
	regSQL regressionKind = iota
	regClientCommand
	regCopyIn
	regCopyOut
)

var (
	regCopyInPattern  = regexp.MustCompile(`(?is)\bfrom\s+stdin\b`)
	regCopyOutPattern = regexp.MustCompile(`(?is)\bto\s+stdout\b`)
	regVarPattern     = regexp.MustCompile(`:'[^']*'|:"[^"]*"|:[a-zA-Z_][a-zA-Z_0-9]*`)
)

// runRegressionStatement executes one scheduled statement and returns its
// outcome plus the SQLSTATE ("" when the statement succeeded or is a client
// command).
func runRegressionStatement(t *testing.T, database *Catalog, statement regStatement, unsupported map[string]bool) (regressionOutcome, string) {
	switch statement.kind {
	case regClientCommand:
		return regClient, ""
	case regCopyIn, regCopyOut:
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		var err error
		if statement.kind == regCopyIn {
			_, err = database.CopyFrom(ctx, statement.text, strings.NewReader(statement.data), CopyOptions{MaxRecordBytes: 1 << 20})
		} else {
			_, err = database.CopyTo(ctx, statement.text, io.Discard, CopyOptions{MaxRecordBytes: 1 << 20})
		}
		return classifyRegressionError(err, unsupported), regressionSQLState(err)
	default:
		// Statements containing psql variable interpolation need the client
		// layer; they are not executable engine SQL.
		if regVarPattern.MatchString(statement.text) {
			return regClient, ""
		}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		_, err := database.Exec(ctx, statement.text, 10000)
		return classifyRegressionError(err, unsupported), regressionSQLState(err)
	}
}

func regressionSQLState(err error) string {
	var typed *model.Error
	if errors.As(err, &typed) {
		return typed.Code
	}
	return ""
}

func classifyRegressionError(err error, unsupported map[string]bool) regressionOutcome {
	if err == nil {
		return regPass
	}
	var typed *model.Error
	if errors.As(err, &typed) && typed.Code == "0A000" && unsupported[typed.FeatureID] {
		return regUnsupported
	}
	return regFailed
}

// expectedErrorSet locates each statement in the file's reference
// expected/<name>.out and reports which ones the reference run rejected with
// ERROR:. The .out format echoes each statement verbatim, then prints either
// its result or an ERROR: line, so an ERROR: appearing between a statement's
// echo and the next echo marks that statement's expected outcome.
// Statements that cannot be located report false: their actual outcome is
// then judged without an expected baseline, keeping real failures visible.
func expectedErrorSet(t *testing.T, corpus, name string, statements []regStatement) []bool {
	expected := make([]bool, len(statements))
	data, err := os.ReadFile(filepath.Join(corpus, "expected", name+".out"))
	if err != nil {
		return expected
	}
	// Matching runs in collapsed space so an echo whose line wrapping differs
	// from the .sql source still locates; positions stay consistent because
	// every index is taken against the same collapsed text.
	out := collapseWhitespace(string(data))
	pos := 0
	for i, statement := range statements {
		if statement.kind != regSQL {
			continue
		}
		needle := collapseWhitespace(statement.text)
		idx := strings.Index(out[pos:], needle)
		if idx < 0 {
			continue
		}
		idx += pos
		rest := strings.TrimLeft(out[idx+len(needle):], " ;")
		expected[i] = strings.HasPrefix(rest, "ERROR:")
		pos = idx + len(needle)
	}
	return expected
}

func collapseWhitespace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// firstSQLWord returns the statement's leading identifier, skipping whitespace
// and SQL comments.
func firstSQLWord(s string) string {
	for {
		s = strings.TrimLeft(s, " \t\r\n")
		if strings.HasPrefix(s, "--") {
			if i := strings.IndexByte(s, '\n'); i >= 0 {
				s = s[i+1:]
				continue
			}
			return ""
		}
		if strings.HasPrefix(s, "/*") {
			depth := 1
			i := 2
			for i < len(s) && depth > 0 {
				if strings.HasPrefix(s[i:], "/*") {
					depth++
					i += 2
				} else if strings.HasPrefix(s[i:], "*/") {
					depth--
					i += 2
				} else {
					i++
				}
			}
			s = s[i:]
			continue
		}
		break
	}
	end := 0
	for end < len(s) && (s[end] >= 'a' && s[end] <= 'z' || s[end] >= 'A' && s[end] <= 'Z' || s[end] == '_') {
		end++
	}
	return strings.ToLower(s[:end])
}

// splitRegressionSQL splits a regression .sql file into statements, tracking
// strings (including E” backslash escapes), quoted identifiers, dollar-quoted
// bodies and comments. Lines whose first character is '\' are psql client
// commands. After a COPY ... FROM stdin statement, raw lines up to a lone \.
// are the caller-owned stream data.
func splitRegressionSQL(source string) ([]regStatement, error) {
	var statements []regStatement
	var buf strings.Builder
	line := 1
	stmtLine := 0
	mark := func() {
		if stmtLine == 0 {
			stmtLine = line
		}
	}
	emitSQL := func(text string, lineNo int) {
		if trimmed := strings.TrimSpace(text); trimmed != "" && !commentOnly(trimmed) {
			statements = append(statements, regStatement{text: trimmed, line: lineNo})
		}
	}
	i := 0
	atLineStart := true
	for i < len(source) {
		c := source[i]
		if c == '\n' {
			line++
			atLineStart = true
			buf.WriteByte(c)
			i++
			continue
		}
		if atLineStart && c == '\\' {
			emitSQL(buf.String(), stmtLine)
			buf.Reset()
			stmtLine = 0
			end := strings.IndexByte(source[i:], '\n')
			if end < 0 {
				end = len(source)
			} else {
				end += i
			}
			statements = append(statements, regStatement{text: strings.TrimSpace(source[i:end]), kind: regClientCommand, line: line})
			i = end
			continue
		}
		switch c {
		case ' ', '\t', '\r':
			buf.WriteByte(c)
			i++
		case '-':
			if i+1 < len(source) && source[i+1] == '-' {
				end := strings.IndexByte(source[i:], '\n')
				if end < 0 {
					end = len(source)
				} else {
					end += i
				}
				buf.WriteString(source[i:end])
				i = end
			} else {
				mark()
				atLineStart = false
				buf.WriteByte(c)
				i++
			}
		case '/':
			if i+1 < len(source) && source[i+1] == '*' {
				depth := 1
				j := i + 2
				for j < len(source) && depth > 0 {
					if strings.HasPrefix(source[j:], "/*") {
						depth++
						j += 2
					} else if strings.HasPrefix(source[j:], "*/") {
						depth--
						j += 2
					} else {
						if source[j] == '\n' {
							line++
						}
						j++
					}
				}
				buf.WriteString(source[i:j])
				i = j
				atLineStart = false
			} else {
				mark()
				atLineStart = false
				buf.WriteByte(c)
				i++
			}
		case '\'':
			mark()
			escape := i > 0 && (source[i-1] == 'e' || source[i-1] == 'E') &&
				(i < 2 || !isIdentByte(source[i-2]))
			j := i + 1
			for j < len(source) {
				if escape && source[j] == '\\' {
					j += 2
					continue
				}
				if source[j] == '\n' {
					line++
				}
				if source[j] == '\'' {
					if j+1 < len(source) && source[j+1] == '\'' {
						j += 2
						continue
					}
					j++
					break
				}
				j++
			}
			atLineStart = false
			buf.WriteString(source[i:j])
			i = j
		case '"':
			mark()
			j := i + 1
			for j < len(source) {
				if source[j] == '"' {
					if j+1 < len(source) && source[j+1] == '"' {
						j += 2
						continue
					}
					j++
					break
				}
				j++
			}
			atLineStart = false
			buf.WriteString(source[i:j])
			i = j
		case '$':
			tagEnd := i + 1
			for tagEnd < len(source) && isDollarTagByte(source[tagEnd]) {
				tagEnd++
			}
			if tagEnd < len(source) && source[tagEnd] == '$' {
				mark()
				tag := source[i : tagEnd+1]
				end := strings.Index(source[tagEnd+1:], tag)
				if end < 0 {
					return nil, fmt.Errorf("unterminated dollar quote %q at line %d", tag, line)
				}
				end += tagEnd + 1 + len(tag)
				line += strings.Count(source[i:end], "\n")
				atLineStart = false
				buf.WriteString(source[i:end])
				i = end
			} else {
				mark()
				atLineStart = false
				buf.WriteByte(c)
				i++
			}
		case ';':
			text := strings.TrimSpace(buf.String())
			buf.Reset()
			i++
			if len(text) != 0 && !commentOnly(text) {
				stmt := regStatement{text: text, line: stmtLine}
				if firstSQLWord(text) == "copy" {
					if regCopyInPattern.MatchString(text) {
						stmt.kind = regCopyIn
					} else if regCopyOutPattern.MatchString(text) {
						stmt.kind = regCopyOut
					}
				}
				if stmt.kind == regCopyIn {
					var data strings.Builder
					for i < len(source) {
						end := strings.IndexByte(source[i:], '\n')
						var row string
						if end < 0 {
							row, i = source[i:], len(source)
						} else {
							row = source[i : i+end+1]
							i += end + 1
							line++
						}
						if strings.TrimRight(row, "\r\n") == `\.` {
							break
						}
						data.WriteString(row)
					}
					stmt.data = data.String()
				}
				statements = append(statements, stmt)
			}
			stmtLine = 0
		default:
			mark()
			atLineStart = false
			buf.WriteByte(c)
			i++
		}
	}
	emitSQL(buf.String(), stmtLine)
	return statements, nil
}

// commentOnly reports whether text is entirely whitespace and SQL comments.
func commentOnly(s string) bool {
	for {
		s = strings.TrimLeft(s, " \t\r\n")
		if s == "" {
			return true
		}
		if strings.HasPrefix(s, "--") {
			if i := strings.IndexByte(s, '\n'); i >= 0 {
				s = s[i+1:]
				continue
			}
			return true
		}
		if strings.HasPrefix(s, "/*") {
			depth := 1
			i := 2
			for i < len(s) && depth > 0 {
				if strings.HasPrefix(s[i:], "/*") {
					depth++
					i += 2
				} else if strings.HasPrefix(s[i:], "*/") {
					depth--
					i += 2
				} else {
					i++
				}
			}
			s = s[i:]
			continue
		}
		return false
	}
}

func isIdentByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$'
}

func isDollarTagByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_'
}
