package partition

import (
	"testing"

	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
)

func TestRangeRouterPrunesOneSidedAndNullSentinelSpans(t *testing.T) {
	integer := model.Type{ID: 20, Modifier: -1, Storage: model.TypeInt64}
	operatorClass, ok := builtin.LookupDefaultOperatorClass("btree", integer.ID)
	if !ok {
		t.Fatal("missing integer operator class")
	}
	key := model.KeyElement{Column: 1, Type: integer, OperatorClass: operatorClass.ID}
	layout := model.TypeLayout{Type: integer}

	lowBound := &model.PartitionBound{
		Strategy:   'r',
		Definition: "FOR VALUES FROM (MINVALUE) TO (100)",
		Lower:      []model.PartitionDatum{{Kind: model.PartitionDatumMin, Layout: layout}},
		Upper:      []model.PartitionDatum{{Kind: model.PartitionDatumValue, Layout: layout, Value: model.Int64Val(100)}},
	}
	midBound := &model.PartitionBound{
		Strategy:   'r',
		Definition: "FOR VALUES FROM (100) TO (200)",
		Lower:      []model.PartitionDatum{{Kind: model.PartitionDatumValue, Layout: layout, Value: model.Int64Val(100)}},
		Upper:      []model.PartitionDatum{{Kind: model.PartitionDatumValue, Layout: layout, Value: model.Int64Val(200)}},
	}
	highBound := &model.PartitionBound{
		Strategy:   'r',
		Definition: "FOR VALUES FROM (200) TO (MAXVALUE)",
		Lower:      []model.PartitionDatum{{Kind: model.PartitionDatumValue, Layout: layout, Value: model.Int64Val(200)}},
		Upper:      []model.PartitionDatum{{Kind: model.PartitionDatumMax, Layout: layout}},
	}
	parent := partitionDescriptor(t, 300, 10300, "metrics", 0, lowBound, key)
	pLow := partitionDescriptor(t, 301, 10301, "metrics_low", parent.ID(), lowBound, key)
	pMid := partitionDescriptor(t, 302, 10302, "metrics_mid", parent.ID(), midBound, key)
	pHigh := partitionDescriptor(t, 303, 10303, "metrics_high", parent.ID(), highBound, key)

	router, err := NewRouter(t.Context(), Options{
		Parent:   parent,
		Children: []*model.Descriptor{pLow, pMid, pHigh},
		Encoder:  integerEncoder{},
		Limits:   DefaultLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// k >= 150 with default NULLS LAST emits Upper = {Values: [NULL], Inclusive: false}.
	ge150 := []storage.KeySpan{{
		Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(150)}, Inclusive: true},
		Upper: storage.KeyBound{Values: []model.Value{model.NullVal(model.TypeInt64)}, Inclusive: false},
	}}
	targets, err := router.Prune(t.Context(), ge150)
	if err != nil {
		t.Fatalf("Prune(k >= 150) failed: %v", err)
	}
	if len(targets) != 2 || targets[0].Ref.ObjectID != pMid.ID() || targets[1].Ref.ObjectID != pHigh.ID() {
		t.Fatalf("Prune(k >= 150) = %+v, want [pMid, pHigh]", targets)
	}

	// k > 200 should select only pHigh.
	gt200 := []storage.KeySpan{{
		Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(200)}, Inclusive: false},
		Upper: storage.KeyBound{Values: []model.Value{model.NullVal(model.TypeInt64)}, Inclusive: false},
	}}
	targets, err = router.Prune(t.Context(), gt200)
	if err != nil {
		t.Fatalf("Prune(k > 200) failed: %v", err)
	}
	if len(targets) != 1 || targets[0].Ref.ObjectID != pHigh.ID() {
		t.Fatalf("Prune(k > 200) = %+v, want [pHigh]", targets)
	}

	// k < 100 should select only pLow.
	lt100 := []storage.KeySpan{{
		Lower: storage.KeyBound{Unbounded: true},
		Upper: storage.KeyBound{Values: []model.Value{model.Int64Val(100)}, Inclusive: false},
	}}
	targets, err = router.Prune(t.Context(), lt100)
	if err != nil {
		t.Fatalf("Prune(k < 100) failed: %v", err)
	}
	if len(targets) != 1 || targets[0].Ref.ObjectID != pLow.ID() {
		t.Fatalf("Prune(k < 100) = %+v, want [pLow]", targets)
	}

	// k IS NOT NULL emits Lower = Unbounded, Upper = {Values: [NULL], Inclusive: false}.
	notNull := []storage.KeySpan{{
		Lower: storage.KeyBound{Unbounded: true},
		Upper: storage.KeyBound{Values: []model.Value{model.NullVal(model.TypeInt64)}, Inclusive: false},
	}}
	targets, err = router.Prune(t.Context(), notNull)
	if err != nil {
		t.Fatalf("Prune(k IS NOT NULL) failed: %v", err)
	}
	if len(targets) != 3 {
		t.Fatalf("Prune(k IS NOT NULL) = %+v, want all 3 partitions", targets)
	}
}
