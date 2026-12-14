package span_test

import (
	"testing"

	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
)

func TestDomainRangeValidationRejectsOutOfRangeCrossTypeBounds(t *testing.T) {
	t.Run("dom_int2 relabeled to int2 rejects out-of-range int4 literal", func(t *testing.T) {
		domainInt2 := model.Type{ID: 90011, Modifier: -1, Storage: model.TypeInt64}
		int2Type := model.Type{ID: 21, Modifier: -1, Storage: model.TypeInt64}
		int4Type := model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}
		f := setup(t, domainInt2)
		int2Layout, err := f.b.AddLayout(t.Context(), model.TypeLayout{Type: int2Type})
		if err != nil {
			t.Fatal(err)
		}
		int4Layout, err := f.b.AddLayout(t.Context(), model.TypeLayout{Type: int4Type})
		if err != nil {
			t.Fatal(err)
		}
		relabel := f.add(ir.Scalar{Kind: ir.Relabel, Layout: int2Layout, Nullable: true, CastContext: ir.ImplicitCast}, []ir.ScalarID{f.slots[0]}, model.Value{})
		outOfRange := f.add(ir.Scalar{Kind: ir.Const, Layout: int4Layout}, nil, model.Int64Val(100000))
		inRange := f.add(ir.Scalar{Kind: ir.Const, Layout: int4Layout}, nil, model.Int64Val(100))

		// int24lt(relabel(dom_int2 -> int2), 100000::int4) must NOT narrow with an out-of-range int2 bound.
		predOut := f.call(160, 0, relabel, outOfRange)
		predIn := f.call(160, 0, relabel, inRange)
		g := f.graph()

		resOut := extract(t, g, predOut, f.keys, nil, limits())
		if resOut.Empty || resOut.Residual != predOut || len(resOut.Spans) != 1 || !resOut.Spans[0].Lower.Unbounded || !resOut.Spans[0].Upper.Unbounded {
			t.Fatalf("out-of-range int4 bound on dom_int2 should widen conservatively, got %+v", resOut)
		}
		resIn := extract(t, g, predIn, f.keys, nil, limits())
		if resIn.Empty || resIn.Residual != 0 || len(resIn.Spans) != 1 || resIn.Spans[0].Upper.Values[0].IntVal != 100 {
			t.Fatalf("in-range int4 bound on dom_int2 should narrow to < 100, got %+v", resIn)
		}
	})

	t.Run("dom_float4 relabeled to float4 rejects out-of-range float8 literal", func(t *testing.T) {
		domainFloat4 := model.Type{ID: 90012, Modifier: -1, Storage: model.TypeFloat64}
		float4Type := model.Type{ID: 700, Modifier: -1, Storage: model.TypeFloat64}
		float8Type := model.Type{ID: 701, Modifier: -1, Storage: model.TypeFloat64}
		f := setup(t, domainFloat4)
		float4Layout, err := f.b.AddLayout(t.Context(), model.TypeLayout{Type: float4Type})
		if err != nil {
			t.Fatal(err)
		}
		float8Layout, err := f.b.AddLayout(t.Context(), model.TypeLayout{Type: float8Type})
		if err != nil {
			t.Fatal(err)
		}
		relabel := f.add(ir.Scalar{Kind: ir.Relabel, Layout: float4Layout, Nullable: true, CastContext: ir.ImplicitCast}, []ir.ScalarID{f.slots[0]}, model.Value{})
		huge := f.add(ir.Scalar{Kind: ir.Const, Layout: float8Layout}, nil, model.Float64Val(1e300))
		pred := f.call(299, 0, relabel, huge) // float48eq
		res := extract(t, f.graph(), pred, f.keys, nil, limits())
		if res.Empty || res.Residual != pred || len(res.Spans) != 1 || !res.Spans[0].Lower.Unbounded || !res.Spans[0].Upper.Unbounded {
			t.Fatalf("out-of-range float8 bound on dom_float4 should widen conservatively, got %+v", res)
		}
	})

	t.Run("unrelabeled domain rejects cross-type builtin literal", func(t *testing.T) {
		domainInt2 := model.Type{ID: 90013, Modifier: -1, Storage: model.TypeInt64}
		int4Type := model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}
		f := setup(t, domainInt2)
		int4Layout, err := f.b.AddLayout(t.Context(), model.TypeLayout{Type: int4Type})
		if err != nil {
			t.Fatal(err)
		}
		val := f.add(ir.Scalar{Kind: ir.Const, Layout: int4Layout}, nil, model.Int64Val(100000))
		pred := f.call(158, 0, f.slots[0], val)
		res := extract(t, f.graph(), pred, f.keys, nil, limits())
		if res.Empty || res.Residual != pred || len(res.Spans) != 1 || !res.Spans[0].Lower.Unbounded || !res.Spans[0].Upper.Unbounded {
			t.Fatalf("unrelabeled domain must reject cross-type literal, got %+v", res)
		}
	})
}
