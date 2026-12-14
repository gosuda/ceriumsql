package zpgparse

import (
	"strings"
	"testing"

	p "github.com/gosuda/supersql-alpha/internal/zpgparse/internal/pgproto"
)

func TestDeparseQuotesPreviouslyUnquotedIdentifiersAndParens(t *testing.T) {
	t.Run("window and OVER names", func(t *testing.T) {
		tree, err := Parse(`SELECT count(*) OVER "w; DROP TABLE x" FROM t WINDOW "w; DROP TABLE x" AS (ORDER BY a)`)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Deparse(tree)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Count(got, `"w; DROP TABLE x"`) != 2 {
			t.Fatalf("expected quoted window/OVER identifier twice, got: %s", got)
		}
		reparsed, err := Parse(got)
		if err != nil || len(reparsed.Stmts) != 1 {
			t.Fatalf("reparsing deparsed SQL failed: stmts=%d err=%v sql=%s", len(reparsed.Stmts), err, got)
		}
	})

	t.Run("JOIN USING alias", func(t *testing.T) {
		tree, err := Parse(`SELECT * FROM t1 JOIN t2 USING (id) AS "a; DROP TABLE x"`)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Deparse(tree)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(got, `AS "a; DROP TABLE x"`) {
			t.Fatalf("expected quoted JOIN USING alias, got: %s", got)
		}
		reparsed, err := Parse(got)
		if err != nil || len(reparsed.Stmts) != 1 {
			t.Fatalf("reparsing deparsed SQL failed: err=%v sql=%s", err, got)
		}
	})

	t.Run("pg_catalog type name", func(t *testing.T) {
		tree, err := Parse(`SELECT 1::pg_catalog."int4; --"`)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Deparse(tree)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(got, `pg_catalog."int4; --"`) {
			t.Fatalf("expected quoted pg_catalog type name, got: %s", got)
		}
		reparsed, err := Parse(got)
		if err != nil || len(reparsed.Stmts) != 1 {
			t.Fatalf("reparsing deparsed SQL failed: err=%v sql=%s", err, got)
		}
	})

	t.Run("IMPORT FOREIGN SCHEMA remote schema", func(t *testing.T) {
		tree, err := Parse(`IMPORT FOREIGN SCHEMA "s; DROP TABLE x" FROM SERVER srv INTO local_s`)
		if err != nil {
			t.Fatal(err)
		}
		got, err := Deparse(tree)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(got, `IMPORT FOREIGN SCHEMA "s; DROP TABLE x"`) {
			t.Fatalf("expected quoted remote schema, got: %s", got)
		}
		reparsed, err := Parse(got)
		if err != nil || len(reparsed.Stmts) != 1 {
			t.Fatalf("reparsing deparsed SQL failed: err=%v sql=%s", err, got)
		}
	})

	t.Run("ColumnDef StorageName and Compression", func(t *testing.T) {
		tree := &ParseResult{Stmts: []*p.RawStmt{{Stmt: &p.Node{Node: &p.Node_CreateStmt{CreateStmt: &p.CreateStmt{
			Relation: &p.RangeVar{Relname: "t", Inh: true},
			TableElts: []*p.Node{{Node: &p.Node_ColumnDef{ColumnDef: &p.ColumnDef{
				Colname:     "c",
				TypeName:    &p.TypeName{Names: []*p.Node{p.MakeStrNode("text")}},
				StorageName: "ext; --",
				Compression: "lz4; --",
			}}}},
		}}}}}}
		got, err := Deparse(tree)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(got, `STORAGE "ext; --"`) || !strings.Contains(got, `COMPRESSION "lz4; --"`) {
			t.Fatalf("expected quoted STORAGE and COMPRESSION, got: %s", got)
		}
	})

	t.Run("DO dollar-quote collision avoidance", func(t *testing.T) {
		for _, body := range []string{
			"BEGIN PERFORM '$$'; PERFORM '$outer$'; END;",
			"BEGIN PERFORM '$$'; PERFORM '$outer$'; PERFORM '$d0$'; END;$",
			"trailing dollar$",
		} {
			tree := &ParseResult{Stmts: []*p.RawStmt{{Stmt: &p.Node{Node: &p.Node_DoStmt{DoStmt: &p.DoStmt{
				Args: []*p.Node{{Node: &p.Node_DefElem{DefElem: &p.DefElem{
					Defname: "as",
					Arg:     p.MakeStrNode(body),
				}}}},
			}}}}}}
			got, err := Deparse(tree)
			if err != nil {
				t.Fatalf("Deparse(%q): %v", body, err)
			}
			reparsed, err := Parse(got)
			if err != nil || len(reparsed.Stmts) != 1 {
				t.Fatalf("reparse failed for body %q: err=%v sql=%s", body, err, got)
			}
			doStmt := reparsed.Stmts[0].Stmt.GetDoStmt()
			if doStmt == nil || len(doStmt.Args) != 1 || doStmt.Args[0].GetDefElem().GetArg().GetString_().GetSval() != body {
				t.Fatalf("DO body round-trip mismatch for %q: sql=%s", body, got)
			}
		}
	})

	t.Run("NullTest and IS NOT DISTINCT FROM parentheses", func(t *testing.T) {
		for _, sql := range []string{
			`SELECT (a OR b) IS NULL`,
			`SELECT (a OR b) IS NOT DISTINCT FROM (c OR d)`,
		} {
			tree, err := Parse(sql)
			if err != nil {
				t.Fatalf("Parse(%q): %v", sql, err)
			}
			got, err := Deparse(tree)
			if err != nil {
				t.Fatalf("Deparse(%q): %v", sql, err)
			}
			if got != sql {
				t.Fatalf("Deparse(%q) = %q, want %q", sql, got, sql)
			}
		}
	})
}

func TestDepthCapsPreventStackOverflow(t *testing.T) {
	deepSQL := "SELECT 1" + strings.Repeat(" + 1", 600)
	tree, err := Parse(deepSQL)
	if err != nil {
		t.Fatalf("expected LALR parser to accept left-recursive SQL, got %v", err)
	}
	if _, err := Deparse(tree); err == nil {
		t.Fatal("expected Deparse to reject AST exceeding max depth")
	}
	if _, err := Normalize(deepSQL); err == nil {
		t.Fatal("expected Normalize to reject AST exceeding max depth")
	}
	if _, err := ParseToJSON(deepSQL); err == nil {
		t.Fatal("expected ParseToJSON to reject AST exceeding max depth")
	}
	if _, err := Summary(deepSQL, 0); err == nil {
		t.Fatal("expected Summary to reject AST exceeding max depth")
	}
}

func TestPLpgSQLUnicodeUescapeRejectsChainedUnicodeTokens(t *testing.T) {
	chained := "BEGIN RETURN " + strings.Repeat("U&'a' UESCAPE ", 200) + "'!'; END;"
	if _, err := ParsePLpgSQL(chained, PLpgSQLConfig{}); err == nil {
		t.Fatal("expected chained U& ... UESCAPE U& ... to return an error")
	}
	consecutive := "BEGIN RETURN " + strings.Repeat("U&'a' ", 200) + "; END;"
	if _, err := ParsePLpgSQL(consecutive, PLpgSQLConfig{}); err == nil {
		t.Fatal("expected malformed consecutive U& literals to return an error")
	}
}
