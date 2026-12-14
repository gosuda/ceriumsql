package normalize_test

import (
	"testing"

	"github.com/gosuda/supersql-alpha/internal/query/ir"
)

func TestProjectionCompositionPreservesMayError(t *testing.T) {
	// General (non-Row FieldSelect) MayError inner projection must NOT be composed
	// away when the outer query drops the erroring column.
	for _, sql := range []string{
		`SELECT 1 FROM (SELECT 1 / x AS err FROM (VALUES (0)) AS t(x)) AS sub`,
		`SELECT 1 FROM (SELECT CASE WHEN x = 0 THEN 1 / x ELSE 0 END AS err FROM (VALUES (0)) AS t(x)) AS sub`,
		`SELECT (s.r).f2, CASE WHEN false THEN s.r ELSE NULL END FROM (SELECT ROW(1 / x, x) AS r FROM (VALUES (0)) AS t(x)) AS s`,
		`SELECT (s.r).f1, s.r FROM (SELECT ROW(1 / x, x) AS r FROM (VALUES (0)) AS t(x)) AS s`,
	} {
		t.Run(sql, func(t *testing.T) {
			graph := normalized(t, bound(t, sql))
			root, ok := graph.Rel(graph.Root())
			if !ok {
				t.Fatal("missing normalized root")
			}
			if !root.Effects.MayError {
				t.Fatalf("normalized root dropped MayError effect: %+v", root.Effects)
			}
			foundInnerMayErrorProject := false
			for id := ir.RelID(1); id <= ir.RelID(graph.RelCount()); id++ {
				if id == graph.Root() {
					continue
				}
				rel, _ := graph.Rel(id)
				if rel.Kind == ir.Project && rel.Effects.MayError {
					foundInnerMayErrorProject = true
					break
				}
			}
			if !foundInnerMayErrorProject {
				t.Fatal("inner MayError Project was unexpectedly composed away")
			}
		})
	}
}

func TestAggregateAndWindowEffectsRecomputed(t *testing.T) {
	for _, sql := range []string{
		`SELECT count(*) FILTER (WHERE x = ANY(SELECT y FROM (VALUES (1)) s(y))) FROM (VALUES (1)) t(x)`,
		`SELECT sum(1 / x) OVER (ORDER BY x RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM (VALUES (1)) t(x)`,
		`SELECT sum(x) FILTER (WHERE 1 / x > 0) FROM (VALUES (1)) t(x)`,
	} {
		t.Run(sql, func(t *testing.T) {
			// normalized() calls normalize.Normalize which verifies the rebuilt IR graph.
			graph := normalized(t, bound(t, sql))
			root, ok := graph.Rel(graph.Root())
			if !ok {
				t.Fatal("missing normalized root")
			}
			if !root.Effects.MayError {
				t.Fatalf("expected root Effects.MayError=true, got %+v", root.Effects)
			}
		})
	}
}
