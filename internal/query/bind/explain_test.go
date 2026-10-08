package bind_test

import (
	"testing"

	"github.com/gosuda/supersql-alpha/internal/query/bind"
	"github.com/gosuda/supersql-alpha/internal/zpgparse"
)

func TestBindExplainOptionsAndNestedStatement(t *testing.T) {
	sql := `EXPLAIN (ANALYZE false, VERBOSE, COSTS off, SETTINGS, BUFFERS false, WAL false, TIMING false, SUMMARY false, FORMAT JSON, MEMORY, GENERIC_PLAN) SELECT $1::integer`
	parsed, err := zpgparse.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	bound, err := bind.BindCommand(t.Context(), parsed.Stmts[0], bindingOptions(sql))
	if err != nil {
		t.Fatal(err)
	}
	command, ok := bound.Command().(bind.ExplainCommand)
	if !ok || command.Query.GetSelectStmt() == nil {
		t.Fatalf("EXPLAIN command=%T query=%v", bound.Command(), command.Query)
	}
	options := command.Options
	if options.Analyze || !options.Verbose || options.Costs || !options.Settings || options.Buffers || options.WAL || options.Timing || options.Summary || !options.Memory || !options.GenericPlan || options.Format != bind.ExplainJSON || options.Serialize != bind.ExplainNoSerialization {
		t.Fatalf("EXPLAIN options=%+v", options)
	}
}

func TestBindExplainAnalyzeSerializationDefaults(t *testing.T) {
	sql := `EXPLAIN (ANALYZE, BUFFERS, WAL, SERIALIZE BINARY) SELECT 1`
	parsed, err := zpgparse.Parse(sql)
	if err != nil {
		t.Fatal(err)
	}
	bound, err := bind.BindCommand(t.Context(), parsed.Stmts[0], bindingOptions(sql))
	if err != nil {
		t.Fatal(err)
	}
	options := bound.Command().(bind.ExplainCommand).Options
	if !options.Analyze || !options.Buffers || !options.WAL || !options.Timing || !options.Summary || options.Serialize != bind.ExplainSerializeBinary {
		t.Fatalf("EXPLAIN ANALYZE options=%+v", options)
	}
}

func TestBindExplainRejectsExecutionOnlyOptionsWithoutAnalyze(t *testing.T) {
	for _, sql := range []string{
		`EXPLAIN (TIMING true) SELECT 1`,
		`EXPLAIN (BUFFERS true) SELECT 1`,
		`EXPLAIN (WAL true) SELECT 1`,
		`EXPLAIN (SERIALIZE TEXT) SELECT 1`,
		`EXPLAIN (ANALYZE, GENERIC_PLAN) SELECT 1`,
	} {
		parsed, err := zpgparse.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		_, err = bind.BindCommand(t.Context(), parsed.Stmts[0], bindingOptions(sql))
		requireCode(t, err, "22023")
	}
}
