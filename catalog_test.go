package ceriumsql

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"gosuda.org/ceriumsql/internal/dataplane/storage/neosepia"
	"gosuda.org/ceriumsql/internal/model"
)

// execSQL runs one statement through the public Catalog.Exec surface and
// fails the test on error.
func execSQL(t *testing.T, ctx context.Context, database *Catalog, statement string) outcome {
	t.Helper()
	outcome, err := database.exec(ctx, statement, 0)
	if err != nil {
		t.Fatalf("%q: %v", statement, err)
	}
	return outcome
}

// queryValue runs one single-column query and returns its first row's value.
func queryValue(t *testing.T, ctx context.Context, database *Catalog, statement string) model.Value {
	t.Helper()
	outcome := execSQL(t, ctx, database, statement)
	if len(outcome.Rows) != 1 || len(outcome.Rows[0]) != 1 {
		t.Fatalf("%q: want one row one column, got %+v", statement, outcome.Rows)
	}
	return outcome.Rows[0][0]
}

// TestRuntimeCatalogResolution proves runtime OID-resolution catalog reads work
// through the public execution surface: regclass casts, visibility and
// description lookups all read the OID collection the plan never scans.
func TestRuntimeCatalogResolution(t *testing.T) {
	if testing.Short() {
		t.Skip("long end-to-end fixture; run without -short")
	}
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	execSQL(t, ctx, database, `CREATE TABLE tt (id bigint PRIMARY KEY)`)

	if got := queryValue(t, ctx, database, `SELECT 'tt'::regclass::text`); got.StrVal != "tt" {
		t.Fatalf("regclass::text = %q, want tt", got.StrVal)
	}
	if got := queryValue(t, ctx, database, `SELECT pg_table_is_visible('tt'::regclass)`); got.IntVal == 0 {
		t.Fatal("pg_table_is_visible = false, want true")
	}
	if got := queryValue(t, ctx, database, `SELECT obj_description('tt'::regclass)`); !got.IsNull {
		t.Fatalf("obj_description = %v, want NULL", got)
	}
}

// TestSequenceRuntime proves sequence builtins execute through the public
// surface inside and outside transactions, and that serial columns resolve
// their owning sequence through pg_get_serial_sequence.
func TestSequenceRuntime(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	execSQL(t, ctx, database, `CREATE SEQUENCE s`)
	execSQL(t, ctx, database, `CREATE TABLE tt (id bigint PRIMARY KEY)`)

	if got := queryValue(t, ctx, database, `SELECT nextval('s')`); got.IntVal != 1 {
		t.Fatalf("nextval = %d, want 1", got.IntVal)
	}
	if got := queryValue(t, ctx, database, `SELECT currval('s')`); got.IntVal != 1 {
		t.Fatalf("currval = %d, want 1", got.IntVal)
	}
	execSQL(t, ctx, database, `SELECT setval('s', 5)`)
	if got := queryValue(t, ctx, database, `SELECT nextval('s')`); got.IntVal != 6 {
		t.Fatalf("nextval after setval = %d, want 6", got.IntVal)
	}
	if got := queryValue(t, ctx, database, `SELECT lastval()`); got.IntVal != 6 {
		t.Fatalf("lastval = %d, want 6", got.IntVal)
	}

	// Sequence calls inside an explicit transaction see their own calls.
	execSQL(t, ctx, database, `BEGIN`)
	if got := queryValue(t, ctx, database, `SELECT nextval('s')`); got.IntVal != 7 {
		t.Fatalf("in-transaction nextval = %d, want 7", got.IntVal)
	}
	if got := queryValue(t, ctx, database, `SELECT currval('s')`); got.IntVal != 7 {
		t.Fatalf("in-transaction currval = %d, want 7", got.IntVal)
	}
	execSQL(t, ctx, database, `COMMIT`)

	// A prepared statement wrapping nextval binds and executes.
	execSQL(t, ctx, database, `PREPARE p1 AS SELECT nextval('s')`)
	if got := queryValue(t, ctx, database, `EXECUTE p1`); got.IntVal != 8 {
		t.Fatalf("prepared nextval = %d, want 8", got.IntVal)
	}

	// Serial and identity columns both resolve their owning sequence.
	execSQL(t, ctx, database, `CREATE TABLE st (id serial PRIMARY KEY, v int)`)
	execSQL(t, ctx, database, `CREATE TABLE it (id bigint PRIMARY KEY GENERATED ALWAYS AS IDENTITY, v int)`)
	if got := queryValue(t, ctx, database, `SELECT pg_get_serial_sequence('st', 'id')`); got.StrVal != "public.st_id_seq" {
		t.Fatalf("pg_get_serial_sequence(serial) = %q, want public.st_id_seq", got.StrVal)
	}
	if got := queryValue(t, ctx, database, `SELECT pg_get_serial_sequence('it', 'id')`); got.StrVal != "public.it_id_seq" {
		t.Fatalf("pg_get_serial_sequence(identity) = %q, want public.it_id_seq", got.StrVal)
	}
	if got := queryValue(t, ctx, database, `SELECT pg_get_serial_sequence('tt', 'id')`); !got.IsNull {
		t.Fatalf("pg_get_serial_sequence(plain) = %v, want NULL", got)
	}

	// Serial defaults draw from the owning sequence.
	execSQL(t, ctx, database, `INSERT INTO st (v) VALUES (1), (2)`)
	outcome := execSQL(t, ctx, database, `SELECT id FROM st ORDER BY id`)
	if len(outcome.Rows) != 2 || outcome.Rows[0][0].IntVal != 1 || outcome.Rows[1][0].IntVal != 2 {
		t.Fatalf("serial ids = %+v, want 1,2", outcome.Rows)
	}
}

// TestAnalyzeExecution proves ANALYZE publishes statistics mutations through
// the transaction resolver, for a named table and for all tables.
func TestAnalyzeExecution(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	execSQL(t, ctx, database, `CREATE TABLE tt (id bigint PRIMARY KEY, v int)`)
	execSQL(t, ctx, database, `INSERT INTO tt VALUES (1, 10), (2, 20)`)
	execSQL(t, ctx, database, `ANALYZE tt`)
	execSQL(t, ctx, database, `ANALYZE`)
}

// TestPartialIndexPredicate proves a partial index predicate rebinds after
// creation: reads on the indexed table keep working once the index exists.
func TestPartialIndexPredicate(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	execSQL(t, ctx, database, `CREATE TABLE pi (id bigint PRIMARY KEY, v int)`)
	execSQL(t, ctx, database, `INSERT INTO pi VALUES (1, 10), (2, 20), (3, 30)`)
	execSQL(t, ctx, database, `CREATE INDEX pi_v ON pi (v) WHERE id > 0`)

	if got := queryValue(t, ctx, database, `SELECT count(*) FROM pi`); got.IntVal != 3 {
		t.Fatalf("count after partial index = %d, want 3", got.IntVal)
	}
	if got := queryValue(t, ctx, database, `SELECT v FROM pi WHERE id = 2`); got.IntVal != 20 {
		t.Fatalf("point read after partial index = %d, want 20", got.IntVal)
	}
}

// TestJSONTableOrdinality proves JSON_TABLE dispatches through the row-source
// path and FOR ORDINALITY columns carry PostgreSQL's bigint type.
func TestJSONTableOrdinality(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	outcome := execSQL(t, ctx, database,
		`SELECT n, x FROM JSON_TABLE('[10,20]', '$[*]' COLUMNS (n FOR ORDINALITY, x int PATH '$')) jt`)
	if len(outcome.Rows) != 2 {
		t.Fatalf("JSON_TABLE rows = %+v, want 2 rows", outcome.Rows)
	}
	if outcome.Columns[0].Type.ID != 20 {
		t.Fatalf("FOR ORDINALITY type id = %d, want 20 (int8)", outcome.Columns[0].Type.ID)
	}
	if outcome.Rows[0][0].IntVal != 1 || outcome.Rows[0][1].IntVal != 10 ||
		outcome.Rows[1][0].IntVal != 2 || outcome.Rows[1][1].IntVal != 20 {
		t.Fatalf("JSON_TABLE values = %+v, want (1,10),(2,20)", outcome.Rows)
	}
}

// TestLogicalCatalogRelations proves logical catalog relation scans declare
// every storage collection their emitters read — catalog namespace and
// descriptor rows, statistics, and sequence state — under the transaction's
// read coverage, and that excluded non-nullable fields still reject with
// 0A000 while ordinary columns project normally.
func TestLogicalCatalogRelations(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	execSQL(t, ctx, database, `CREATE TABLE t (id bigint PRIMARY KEY, v int)`)
	execSQL(t, ctx, database, `CREATE SEQUENCE sq`)

	if got := queryValue(t, ctx, database, `SELECT relname FROM pg_catalog.pg_class WHERE relname = 't'`); got.StrVal != "t" {
		t.Fatalf("pg_class relname = %q, want t", got.StrVal)
	}
	if got := queryValue(t, ctx, database, `SELECT count(*) FROM pg_class`); got.IntVal < 1 {
		t.Fatalf("pg_class count = %d, want >= 1", got.IntVal)
	}
	if got := queryValue(t, ctx, database, `SELECT count(*) FROM pg_catalog.pg_tables`); got.IntVal < 1 {
		t.Fatalf("pg_tables count = %d, want >= 1", got.IntVal)
	}
	if got := queryValue(t, ctx, database, `SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname = 'public'`); got.StrVal != "public" {
		t.Fatalf("pg_namespace nspname = %q, want public", got.StrVal)
	}
	// Attribute rows cover every column of every catalog relation plus user
	// tables — the scan row budget must track catalog capacity, not batches.
	if got := queryValue(t, ctx, database, `SELECT attname FROM pg_catalog.pg_attribute WHERE attname = 'v'`); got.StrVal != "v" {
		t.Fatalf("pg_attribute attname = %q, want v", got.StrVal)
	}
	if got := queryValue(t, ctx, database, `SELECT typname FROM pg_catalog.pg_type WHERE typname = 'int4'`); got.StrVal != "int4" {
		t.Fatalf("pg_type typname = %q, want int4", got.StrVal)
	}
	if got := queryValue(t, ctx, database, `SELECT datname FROM pg_catalog.pg_database`); got.StrVal == "" {
		t.Fatal("pg_database datname is empty")
	}
	if got := queryValue(t, ctx, database, `SELECT rolname FROM pg_catalog.pg_roles`); got.StrVal == "" {
		t.Fatal("pg_roles rolname is empty")
	}
	if got := queryValue(t, ctx, database, `SELECT setting FROM pg_catalog.pg_settings WHERE name = 'work_mem'`); got.IsNull {
		t.Fatal("pg_settings work_mem is NULL")
	}

	// name-typed columns order through the SQL key codec.
	outcome := execSQL(t, ctx, database, `SELECT relname FROM pg_class ORDER BY relname LIMIT 2`)
	if len(outcome.Rows) != 2 {
		t.Fatalf("ORDER BY relname rows = %+v, want 2", outcome.Rows)
	}

	// pg_sequences reads live sequence state through the sequence store.
	if got := queryValue(t, ctx, database, `SELECT sequencename FROM pg_catalog.pg_sequences WHERE sequencename = 'sq'`); got.StrVal != "sq" {
		t.Fatalf("pg_sequences sequencename = %q, want sq", got.StrVal)
	}

	// A catalog scan survives PREPARE/EXECUTE.
	execSQL(t, ctx, database, `PREPARE c1 AS SELECT relname FROM pg_class WHERE relname = 't'`)
	if got := queryValue(t, ctx, database, `EXECUTE c1`); got.StrVal != "t" {
		t.Fatalf("EXECUTE c1 relname = %q, want t", got.StrVal)
	}

	// ANALYZE publishes statistics rows that pg_stats projects.
	execSQL(t, ctx, database, `INSERT INTO t VALUES (1, 10), (2, 20)`)
	execSQL(t, ctx, database, `ANALYZE t`)
	if got := queryValue(t, ctx, database, `SELECT count(*) FROM pg_catalog.pg_stats WHERE tablename = 't'`); got.IntVal < 1 {
		t.Fatalf("pg_stats rows for t = %d, want >= 1", got.IntVal)
	}

	// Excluded non-nullable catalog fields reject at bind time even under
	// SELECT *, and excluded relations keep their feature id.
	for _, excluded := range []struct{ statement, feature string }{
		{`SELECT * FROM pg_catalog.pg_class LIMIT 1`, "physical_storage"},
		{`SELECT xmin FROM pg_catalog.pg_class`, "physical_storage"},
		{`SELECT * FROM pg_catalog.pg_policy`, "server_observability"},
	} {
		_, err := database.exec(ctx, excluded.statement, 0)
		if err == nil || sqlStateOf(err) != "0A000" {
			t.Fatalf("%s: expected 0A000, got %v", excluded.statement, err)
		}
		var typed *model.Error
		if !errors.As(err, &typed) || typed.FeatureID != excluded.feature {
			t.Fatalf("%s: expected FeatureID %q, got %v", excluded.statement, excluded.feature, err)
		}
	}
}

// TestDeclaredTypeKeys proves declared enum, domain and composite types work in
// key positions through the public surface: primary and secondary index keys
// resolve through the snapshot-pinned codec, enum keys order by declaration,
// domain keys unwrap to their base ordering, and domain CHECK constraints
// evaluate under the caller's granted invocation budget.
func TestDeclaredTypeKeys(t *testing.T) {
	if testing.Short() {
		t.Skip("long end-to-end fixture; run without -short")
	}
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	execSQL(t, ctx, database, `CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')`)
	execSQL(t, ctx, database, `CREATE TABLE ek (m mood PRIMARY KEY)`)
	execSQL(t, ctx, database, `INSERT INTO ek VALUES ('happy'), ('sad'), ('ok')`)

	if got := queryValue(t, ctx, database, `SELECT string_agg(m::text, ',') FROM (SELECT m FROM ek ORDER BY m) s`); got.StrVal != "sad,ok,happy" {
		t.Fatalf("enum primary key ordering = %q, want declaration order sad,ok,happy", got.StrVal)
	}
	if got := queryValue(t, ctx, database, `SELECT string_agg(m::text, ',') FROM (SELECT m FROM ek WHERE m > 'sad' ORDER BY m) s`); got.StrVal != "ok,happy" {
		t.Fatalf("enum range filter = %q, want ok,happy", got.StrVal)
	}

	execSQL(t, ctx, database, `CREATE TABLE ei (id int PRIMARY KEY, m mood)`)
	execSQL(t, ctx, database, `CREATE INDEX ei_m ON ei (m)`)
	execSQL(t, ctx, database, `INSERT INTO ei VALUES (1, 'happy'), (2, 'sad'), (3, 'ok')`)
	if got := queryValue(t, ctx, database, `SELECT string_agg(id::text, ',') FROM (SELECT id FROM ei WHERE m >= 'ok' ORDER BY m, id) s`); got.StrVal != "3,1" {
		t.Fatalf("enum secondary index range = %q, want 3,1", got.StrVal)
	}

	execSQL(t, ctx, database, `CREATE DOMAIN posint AS int CHECK (VALUE > 0)`)
	execSQL(t, ctx, database, `CREATE TABLE dk (p posint PRIMARY KEY)`)
	execSQL(t, ctx, database, `INSERT INTO dk VALUES (2), (1)`)
	if got := queryValue(t, ctx, database, `SELECT string_agg(p::text, ',') FROM (SELECT p FROM dk ORDER BY p) s`); got.StrVal != "1,2" {
		t.Fatalf("domain primary key ordering = %q, want base order 1,2", got.StrVal)
	}
	if _, err := database.exec(ctx, `INSERT INTO dk VALUES (-1)`, 0); err == nil || sqlStateOf(err) != "23514" {
		t.Fatalf("domain CHECK rejection: expected SQLSTATE 23514, got %v", err)
	}
	if got := queryValue(t, ctx, database, `SELECT string_agg(p::text, ',') FROM (SELECT p FROM dk WHERE p > 1 ORDER BY p) s`); got.StrVal != "2" {
		t.Fatalf("domain comparison = %q, want 2", got.StrVal)
	}

	execSQL(t, ctx, database, `CREATE TABLE di (id int PRIMARY KEY, p posint)`)
	execSQL(t, ctx, database, `CREATE INDEX di_p ON di (p)`)
	execSQL(t, ctx, database, `INSERT INTO di VALUES (1, 10), (2, 20)`)
	if got := queryValue(t, ctx, database, `SELECT id FROM di WHERE p = 20`); got.IntVal != 2 {
		t.Fatalf("domain secondary index lookup = %v, want 2", got)
	}

	execSQL(t, ctx, database, `CREATE DOMAIN mooddom AS mood`)
	execSQL(t, ctx, database, `CREATE TABLE dek (m mooddom PRIMARY KEY)`)
	execSQL(t, ctx, database, `INSERT INTO dek VALUES ('happy'), ('sad'), ('ok')`)
	if got := queryValue(t, ctx, database, `SELECT string_agg(m::text, ',') FROM (SELECT m FROM dek ORDER BY m) s`); got.StrVal != "sad,ok,happy" {
		t.Fatalf("domain-over-enum key ordering = %q, want sad,ok,happy", got.StrVal)
	}
	if got := queryValue(t, ctx, database, `SELECT string_agg(m::text, ',') FROM (SELECT m FROM dek WHERE m >= 'ok'::mooddom ORDER BY m) s`); got.StrVal != "ok,happy" {
		t.Fatalf("domain-over-enum comparison = %q, want ok,happy", got.StrVal)
	}

	execSQL(t, ctx, database, `CREATE TYPE pair AS (a int, b text)`)
	execSQL(t, ctx, database, `CREATE TABLE ck (id int PRIMARY KEY, v pair)`)
	execSQL(t, ctx, database, `INSERT INTO ck VALUES (1, ROW(7, 'x')::pair)`)
	if got := queryValue(t, ctx, database, `SELECT (v).a FROM ck WHERE id = 1`); got.IntVal != 7 {
		t.Fatalf("composite field access = %v, want 7", got)
	}
}

// TestPublicParseErrorState proves syntax errors through the public Catalog.Exec
// surface carry SQLSTATE 42601 like the wire-protocol parse wrapper.
func TestPublicParseErrorState(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	for _, statement := range []string{
		`SELEC 1`,
		`CREATE TABLE (`,
	} {
		_, err := database.exec(ctx, statement, 0)
		if err == nil {
			t.Fatalf("%q: expected a syntax error", statement)
		}
		if code := sqlStateOf(err); code != "42601" {
			t.Fatalf("%q: expected SQLSTATE 42601, got %q (%v)", statement, code, err)
		}
	}
}

// TestAggregateDistinctOrderDefaultWorkMem pins regression coverage for
// DISTINCT and ORDER BY aggregates when Limits.BatchBytes (32 MiB for TOAST)
// is large relative to default work_mem (64 MiB) or reduced session work_mem.
func TestAggregateDistinctOrderDefaultWorkMem(t *testing.T) {
	ctx := t.Context()
	database, err := Open(ctx, OpenOptions{Directory: testDirectory(t), Clock: newTestClock()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	execSQL(t, ctx, database, `CREATE TABLE diff_agg (id int PRIMARY KEY, v int, t text, b bool)`)
	execSQL(t, ctx, database, `INSERT INTO diff_agg VALUES (1, 10, 'alpha', true), (2, 20, 'beta', false), (3, NULL, NULL, NULL)`)

	out, err := database.exec(ctx, `SELECT count(DISTINCT b), string_agg(t, ',' ORDER BY t), array_agg(v ORDER BY v)::text FROM diff_agg`, 0)
	if err != nil {
		t.Fatalf("distinct/ordered aggregate at default work_mem: %v", err)
	}
	if len(out.Rows) != 1 || out.Rows[0][0].IntVal != 2 || out.Rows[0][1].StrVal != "alpha,beta" || out.Rows[0][2].StrVal != "{10,20,NULL}" {
		t.Fatalf("unexpected aggregate result: %+v", out.Rows)
	}

	execSQL(t, ctx, database, `SET work_mem = '8MB'`)
	out, err = database.exec(ctx, `SELECT count(DISTINCT b), string_agg(t, ',' ORDER BY t), array_agg(v ORDER BY v)::text FROM diff_agg`, 0)
	if err != nil {
		t.Fatalf("distinct/ordered aggregate at 8MB work_mem: %v", err)
	}
	if len(out.Rows) != 1 || out.Rows[0][0].IntVal != 2 || out.Rows[0][1].StrVal != "alpha,beta" || out.Rows[0][2].StrVal != "{10,20,NULL}" {
		t.Fatalf("unexpected aggregate result at 8MB work_mem: %+v", out.Rows)
	}
}

func TestPhase4CatalogFenceSecretEncryption(t *testing.T) {
	ctx := t.Context()
	liveKey := testEncryptionKey(t)
	wrongKey := testEncryptionKey(t)
	backupKey := testEncryptionKey(t)
	dir := filepath.Join(t.TempDir(), "encrypted-db")

	db, err := Open(ctx, OpenOptions{
		Directory:     dir,
		Clock:         newTestClock(),
		EncryptionKey: liveKey,
	})
	if err != nil {
		t.Fatalf("Open encrypted DB: %v", err)
	}
	if _, err := db.exec(ctx, `CREATE TABLE vault (id bigint PRIMARY KEY, amount bigint)`, 0); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.exec(ctx, `INSERT INTO vault VALUES (1, 100), (2, 250)`, 0); err != nil {
		t.Fatalf("INSERT: %v", err)
	}

	// Verify fence.secret on disk uses the 65-byte "NSFS\x01" AES-256-GCM envelope.
	rawSecret, err := os.ReadFile(filepath.Join(dir, nativeFenceSecretFile))
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", nativeFenceSecretFile, err)
	}
	if len(rawSecret) != fenceSecretEnvelopeSize {
		t.Fatalf("fence.secret size = %d, want %d", len(rawSecret), fenceSecretEnvelopeSize)
	}
	if !bytes.Equal(rawSecret[:5], []byte("NSFS\x01")) {
		t.Fatalf("fence.secret header = %q, want %q", rawSecret[:5], "NSFS\x01")
	}

	// Verify decodeFenceSecret unit invariants directly.
	if decoded, corrupt, err := decodeFenceSecret(rawSecret, liveKey); err != nil || corrupt || decoded == ([nativeFenceSecretSize]byte{}) {
		t.Fatalf("decodeFenceSecret(valid): corrupt=%v err=%v", corrupt, err)
	}
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"missing key", nil},
		{"wrong key", wrongKey},
		{"short key", []byte("short-key")},
	} {
		if _, corrupt, err := decodeFenceSecret(rawSecret, tc.key); corrupt || !errors.Is(err, ErrInvalidEncryptionKey) || !errors.Is(err, neosepia.ErrInvalidEncryptionKey) {
			t.Fatalf("decodeFenceSecret(%s): corrupt=%v err=%v, want corrupt=false and ErrInvalidEncryptionKey", tc.name, corrupt, err)
		}
	}
	tampered := bytes.Clone(rawSecret)
	tampered[len(tampered)-1] ^= 0xFF
	if _, corrupt, err := decodeFenceSecret(tampered, liveKey); corrupt || !errors.Is(err, ErrInvalidEncryptionKey) {
		t.Fatalf("decodeFenceSecret(tampered ciphertext): corrupt=%v err=%v, want corrupt=false and ErrInvalidEncryptionKey", corrupt, err)
	}
	badMagic := bytes.Clone(rawSecret)
	badMagic[0] = 'X'
	if _, corrupt, err := decodeFenceSecret(badMagic, liveKey); !corrupt || err != nil {
		t.Fatalf("decodeFenceSecret(bad header): corrupt=%v err=%v, want corrupt=true err=nil", corrupt, err)
	}

	// Take both an unencrypted hot backup and an encrypted hot backup before closing.
	plainBackupDir := filepath.Join(t.TempDir(), "plain-backup")
	if err := db.CreateHotBackup(ctx, plainBackupDir); err != nil {
		t.Fatalf("CreateHotBackup: %v", err)
	}
	encBackupDir := filepath.Join(t.TempDir(), "enc-backup")
	if err := db.CreateHotBackupWithOptions(ctx, encBackupDir, BackupOptions{EncryptionKey: backupKey}); err != nil {
		t.Fatalf("CreateHotBackupWithOptions: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopening with missing, wrong, or malformed key must fail with ErrInvalidEncryptionKey.
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"missing key", nil},
		{"wrong key", wrongKey},
		{"short key", []byte("too-short")},
	} {
		if _, err := Open(ctx, OpenOptions{
			Directory:     dir,
			Clock:         newTestClock(),
			EncryptionKey: tc.key,
		}); !errors.Is(err, ErrInvalidEncryptionKey) {
			t.Fatalf("reopen(%s) err = %v, want ErrInvalidEncryptionKey", tc.name, err)
		}
	}

	// Reopening with the right key succeeds and preserves committed data.
	reopened, err := Open(ctx, OpenOptions{
		Directory:     dir,
		Clock:         newTestClock(),
		EncryptionKey: liveKey,
	})
	if err != nil {
		t.Fatalf("reopen with liveKey: %v", err)
	}
	outcome, err := reopened.exec(ctx, `SELECT id, amount FROM vault ORDER BY id`, 0)
	if err != nil {
		t.Fatalf("SELECT after reopen: %v", err)
	}
	wantRows := [][2]int64{{1, 100}, {2, 250}}
	if got := readInt64Rows(t, outcome.Rows); len(got) != len(wantRows) || got[0] != wantRows[0] || got[1] != wantRows[1] {
		t.Fatalf("rows after reopen = %v, want %v", got, wantRows)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopened Close: %v", err)
	}

	// RestoreCheckpoint on unencrypted backup of encrypted DB must return ErrInvalidEncryptionKey
	// (not ErrCorruptBackup) when live key is missing or wrong.
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"missing live key", nil},
		{"wrong live key", wrongKey},
	} {
		_, err := RestoreCheckpoint(ctx, plainBackupDir, OpenOptions{
			Directory:     filepath.Join(t.TempDir(), "plain-fail-"+tc.name),
			Clock:         newTestClock(),
			EncryptionKey: tc.key,
		})
		if !errors.Is(err, ErrInvalidEncryptionKey) {
			t.Fatalf("RestoreCheckpoint(%s) err = %v, want ErrInvalidEncryptionKey", tc.name, err)
		}
		if errors.Is(err, ErrCorruptBackup) {
			t.Fatalf("RestoreCheckpoint(%s) masked key error as ErrCorruptBackup: %v", tc.name, err)
		}
	}

	// RestoreEncryptedCheckpoint rejects wrong/missing live key and succeeds with backupKey + liveKey.
	if _, err := RestoreEncryptedCheckpoint(ctx, encBackupDir, backupKey, OpenOptions{
		Directory:     filepath.Join(t.TempDir(), "enc-wrong-live"),
		Clock:         newTestClock(),
		EncryptionKey: wrongKey,
	}); !errors.Is(err, ErrInvalidEncryptionKey) {
		t.Fatalf("RestoreEncryptedCheckpoint(wrong live key) err = %v, want ErrInvalidEncryptionKey", err)
	}
	if _, err := RestoreEncryptedCheckpoint(ctx, encBackupDir, backupKey, OpenOptions{
		Directory: filepath.Join(t.TempDir(), "enc-missing-live"),
		Clock:     newTestClock(),
	}); !errors.Is(err, ErrInvalidEncryptionKey) {
		t.Fatalf("RestoreEncryptedCheckpoint(missing live key) err = %v, want ErrInvalidEncryptionKey", err)
	}

	restored, err := RestoreEncryptedCheckpoint(ctx, encBackupDir, backupKey, OpenOptions{
		Directory:     filepath.Join(t.TempDir(), "enc-restored"),
		Clock:         newTestClock(),
		EncryptionKey: liveKey,
	})
	if err != nil {
		t.Fatalf("RestoreEncryptedCheckpoint: %v", err)
	}
	defer func() {
		if err := restored.Close(); err != nil {
			t.Errorf("restored Close: %v", err)
		}
	}()
	outcome, err = restored.exec(ctx, `SELECT id, amount FROM vault ORDER BY id`, 0)
	if err != nil {
		t.Fatalf("SELECT restored: %v", err)
	}
	if got := readInt64Rows(t, outcome.Rows); len(got) != len(wantRows) || got[0] != wantRows[0] || got[1] != wantRows[1] {
		t.Fatalf("restored rows = %v, want %v", got, wantRows)
	}
}

func TestPhase4CatalogSubscribeCloseNoLeak(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, OpenOptions{
		Directory:   testDirectory(t),
		Clock:       newTestClock(),
		Maintenance: MaintenanceConfig{Disabled: true},
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	sub := db.Subscribe("events")
	// Publish >100 unread notifications to completely fill the 64-slot buffer
	// so the delivery goroutine blocks attempting to send notification #65.
	for i := range 120 {
		if err := db.Notify("events", fmt.Sprintf("msg-%d", i)); err != nil {
			t.Fatalf("Notify(%d): %v", i, err)
		}
	}

	// Wait until the 64-slot buffer is actually full so the delivery goroutine is
	// blocked on `out.ch <- ...`.
	deadline := time.Now().Add(2 * time.Second)
	for len(sub.ch) < cap(sub.ch) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if len(sub.ch) != cap(sub.ch) {
		t.Fatalf("expected subscriber channel buffer to fill (%d/%d)", len(sub.ch), cap(sub.ch))
	}

	// Close Catalog WITHOUT reading sub.C() or calling sub.Close().
	if err := db.Close(); err != nil {
		t.Fatalf("Catalog.Close: %v", err)
	}

	// Delivery goroutine must exit promptly.
	select {
	case <-sub.done:
	case <-time.After(2 * time.Second):
		t.Fatal("Catalog.Subscribe delivery goroutine leaked after Catalog.Close()")
	}

	// Draining sub.C() must terminate promptly because sub.C() is closed.
	drained := make(chan int, 1)
	go func() {
		count := 0
		for range sub.C() {
			count++
		}
		drained <- count
	}()
	select {
	case count := <-drained:
		if count == 0 {
			t.Fatal("expected buffered notifications before close, got 0")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sub.C() was not closed after Catalog.Close()")
	}

	// Subsequent Wait returns context.Canceled and Close is a safe no-op.
	if _, err := sub.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("sub.Wait after close = %v, want context.Canceled", err)
	}
	sub.Close()

	// Subscribing on an already-closed Catalog returns a pre-closed channel.
	closedSub := db.Subscribe("events")
	select {
	case _, ok := <-closedSub.C():
		if ok {
			t.Fatal("expected closed channel for Subscribe on closed Catalog")
		}
	case <-time.After(time.Second):
		t.Fatal("Subscribe on closed Catalog did not return a closed channel")
	}
}

func TestPhase4CatalogCreateUniqueIndexConcurrently(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	db, _ := openTestDB(t)
	if _, err := db.ExecContext(ctx, `CREATE TABLE conc_items (id bigint PRIMARY KEY, code text NOT NULL, val bigint NOT NULL)`); err != nil {
		t.Fatalf("CREATE TABLE: %v", err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO conc_items SELECT g, 'code-' || g::text, g * 10 FROM generate_series(1, 200) AS g`); err != nil {
		t.Fatalf("INSERT seed rows: %v", err)
	}

	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX CONCURRENTLY idx_conc_items_code ON conc_items (code)`); err != nil {
		t.Fatalf("CREATE UNIQUE INDEX CONCURRENTLY: %v", err)
	}

	// Verify unique constraint is enforced by the newly built concurrent index.
	if _, err := db.ExecContext(ctx, `INSERT INTO conc_items VALUES (999, 'code-42', 420)`); SQLState(err) != "23505" {
		t.Fatalf("duplicate INSERT SQLSTATE = %q (err=%v), want 23505", SQLState(err), err)
	}

	// Verify lookups through the concurrent index return the right row.
	var id, val int64
	if err := db.QueryRowContext(ctx, `SELECT id, val FROM conc_items WHERE code = 'code-137'`).Scan(&id, &val); err != nil {
		t.Fatalf("SELECT by indexed code: %v", err)
	}
	if id != 137 || val != 1370 {
		t.Fatalf("got (id=%d, val=%d), want (137, 1370)", id, val)
	}
}
