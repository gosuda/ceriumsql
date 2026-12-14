package exec

import (
	"testing"

	"github.com/gosuda/supersql-alpha/internal/dataplane/storage"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/builtin"
	"github.com/gosuda/supersql-alpha/internal/query/physical"
)

func TestOwnerKeyInSpansPartialPrefixBounds(t *testing.T) {
	encoder, err := builtin.NewKeyEncoder(950)
	if err != nil {
		t.Fatal(err)
	}
	int64Type := model.Type{ID: 20, Modifier: -1, Storage: model.TypeInt64}
	keyLayout := []storage.KeyColumn{
		{ColumnID: 1, Type: int64Type},
		{ColumnID: 2, Type: int64Type},
	}
	ownerKey, err := encoder.EncodePrefix(t.Context(), keyLayout, []model.Value{model.Int64Val(10), model.Int64Val(5)}, 1024)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		span storage.KeySpan
		want bool
	}{
		{
			name: "inclusive_upper_prefix_match",
			span: storage.KeySpan{
				Lower: storage.KeyBound{Unbounded: true},
				Upper: storage.KeyBound{Values: []model.Value{model.Int64Val(10)}, Inclusive: true},
			},
			want: true,
		},
		{
			name: "exclusive_upper_prefix_reject",
			span: storage.KeySpan{
				Lower: storage.KeyBound{Unbounded: true},
				Upper: storage.KeyBound{Values: []model.Value{model.Int64Val(10)}, Inclusive: false},
			},
			want: false,
		},
		{
			name: "inclusive_lower_prefix_match",
			span: storage.KeySpan{
				Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(10)}, Inclusive: true},
				Upper: storage.KeyBound{Unbounded: true},
			},
			want: true,
		},
		{
			name: "exclusive_lower_prefix_reject",
			span: storage.KeySpan{
				Lower: storage.KeyBound{Values: []model.Value{model.Int64Val(10)}, Inclusive: false},
				Upper: storage.KeyBound{Unbounded: true},
			},
			want: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			factory := &indexOwnerLookupFactory{
				env: &Environment{Keys: encoder},
				scan: physical.ScanSpec{
					Request: storage.PushdownRequest{
						KeyLayout: keyLayout,
						Spans:     []storage.KeySpan{tc.span},
					},
				},
			}
			got, err := factory.ownerKeyInSpans(t.Context(), ownerKey, 1024)
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("ownerKeyInSpans = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestInvocationRootPortalWalksNestedParents(t *testing.T) {
	root := &Portal{}
	child1 := &Portal{borrowed: true}
	child2 := &Portal{borrowed: true}
	rootInv := &invocation{portal: root}
	midInv := &invocation{portal: child1, parent: rootInv}
	leafInv := &invocation{portal: child2, parent: midInv}
	if got := leafInv.rootPortal(); got != root {
		t.Fatalf("rootPortal() = %p, want root %p", got, root)
	}
}
