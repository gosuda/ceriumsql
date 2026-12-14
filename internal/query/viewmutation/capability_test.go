package viewmutation_test

import (
	"context"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/controlplane/catalog"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/viewmutation"
)

type stubCatalog map[model.ObjectID]*model.Descriptor

func (s stubCatalog) Descriptor(_ context.Context, id model.ObjectID) (catalog.PublishedDescriptor, error) {
	d, ok := s[id]
	if !ok {
		return catalog.PublishedDescriptor{}, catalog.ErrUnknownObject
	}
	return catalog.PublishedDescriptor{Descriptor: d}, nil
}

func TestRelationCapabilitiesExcludesGeneratedColumns(t *testing.T) {
	limits := model.DescriptorLimits{MaxBytes: 1 << 20, MaxItems: 1024, MaxDepth: 16}
	intLayout := model.TypeLayout{Type: model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}}
	gen := &model.ExpressionDefinition{SemanticVersion: 1, SQL: "a + 1"}

	tableDesc, err := model.NewDescriptor(t.Context(), model.DescriptorSpec{
		ID: 100, OID: 10100, Version: 1, State: model.StatePublic,
		Name:     model.NamespaceName{Parent: 10, Kind: model.ObjectTable, Name: "t"},
		Physical: model.PhysicalIdentity{Generation: 1, EncodingVersion: 1},
		Table: &model.TableMetadata{
			Owner: 1, Persistence: "p", ColumnIDHighWatermark: 2,
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "a", State: model.StatePublic, Layout: intLayout},
				{ID: 2, Name: "g", State: model.StatePublic, Layout: intLayout, DefaultOID: 20001, Generated: gen, GeneratedStored: true},
			},
			PrimaryKey: []model.KeyElement{{Column: 1, Type: intLayout.Type}},
		},
	}, limits)
	if err != nil {
		t.Fatal(err)
	}

	viewOnlyGen, err := model.NewDescriptor(t.Context(), model.DescriptorSpec{
		ID: 101, OID: 10101, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 10, Kind: model.ObjectView, Name: "v_gen_only"},
		View: &model.ViewMetadata{
			Owner: 1, Persistence: "p", Definition: "SELECT g FROM t",
			Columns: []model.ColumnDescriptor{{ID: 1, Name: "g", State: model.StatePublic, Layout: intLayout}},
			Query:   model.ExpressionDefinition{SemanticVersion: 1, Encoding: []byte{1}},
			Automatic: &model.ViewMutationMetadata{
				BaseRelation: tableDesc.ID(),
				BaseOID:      tableDesc.OID(),
				Columns:      []model.ViewMutationColumn{{View: 1, Base: 2}},
			},
		},
	}, limits)
	if err != nil {
		t.Fatal(err)
	}

	viewMixed, err := model.NewDescriptor(t.Context(), model.DescriptorSpec{
		ID: 102, OID: 10102, Version: 1, State: model.StatePublic,
		Name: model.NamespaceName{Parent: 10, Kind: model.ObjectView, Name: "v_mixed"},
		View: &model.ViewMetadata{
			Owner: 1, Persistence: "p", Definition: "SELECT a, g FROM t",
			Columns: []model.ColumnDescriptor{
				{ID: 1, Name: "a", State: model.StatePublic, Layout: intLayout},
				{ID: 2, Name: "g", State: model.StatePublic, Layout: intLayout},
			},
			Query: model.ExpressionDefinition{SemanticVersion: 1, Encoding: []byte{1}},
			Automatic: &model.ViewMutationMetadata{
				BaseRelation: tableDesc.ID(),
				BaseOID:      tableDesc.OID(),
				Columns:      []model.ViewMutationColumn{{View: 1, Base: 1}, {View: 2, Base: 2}},
			},
		},
	}, limits)
	if err != nil {
		t.Fatal(err)
	}

	cat := stubCatalog{
		tableDesc.ID():   tableDesc,
		viewOnlyGen.ID(): viewOnlyGen,
		viewMixed.ID():   viewMixed,
	}

	// Direct table column checks: regular column is writable; generated column is not.
	caps, err := viewmutation.RelationCapabilities(t.Context(), cat, tableDesc, false, []model.ColumnID{1})
	if err != nil || caps != viewmutation.Delete|viewmutation.Insert|viewmutation.Update {
		t.Fatalf("table col 1 caps = %v, err = %v; want Delete|Insert|Update", caps, err)
	}
	caps, err = viewmutation.RelationCapabilities(t.Context(), cat, tableDesc, false, []model.ColumnID{2})
	if err != nil || caps != viewmutation.Delete {
		t.Fatalf("table generated col 2 caps = %v, err = %v; want Delete only", caps, err)
	}
	caps, err = viewmutation.RelationCapabilities(t.Context(), cat, tableDesc, false, []model.ColumnID{1, 2})
	if err != nil || caps != viewmutation.Delete {
		t.Fatalf("table cols [1,2] caps = %v, err = %v; want Delete only", caps, err)
	}

	// View projecting only a generated column must not advertise Insert or Update.
	caps, err = viewmutation.RelationCapabilities(t.Context(), cat, viewOnlyGen, false, nil)
	if err != nil || caps != viewmutation.Delete {
		t.Fatalf("viewOnlyGen caps = %v, err = %v; want Delete only", caps, err)
	}

	// View projecting both a regular column and a generated column remains
	// insertable/updatable at relation level, while targeting the generated column is rejected.
	caps, err = viewmutation.RelationCapabilities(t.Context(), cat, viewMixed, false, nil)
	if err != nil || caps != viewmutation.Delete|viewmutation.Insert|viewmutation.Update {
		t.Fatalf("viewMixed relation caps = %v, err = %v; want Delete|Insert|Update", caps, err)
	}
	caps, err = viewmutation.RelationCapabilities(t.Context(), cat, viewMixed, false, []model.ColumnID{2})
	if err != nil || caps != viewmutation.Delete {
		t.Fatalf("viewMixed generated col 2 caps = %v, err = %v; want Delete only", caps, err)
	}
}
