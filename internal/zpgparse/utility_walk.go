package zpgparse

import (
	"fmt"

	"google.golang.org/protobuf/reflect/protoreflect"
)

func utilityChildren(m protoreflect.Message, fields []string, visit func(protoreflect.Message)) {
	for _, name := range fields {
		f := utilityField(m, name)
		if f == nil || f.Kind() != protoreflect.MessageKind {
			continue
		}
		if f.IsList() {
			l := m.Get(f).List()
			for i := range l.Len() {
				visit(l.Get(i).Message())
			}
		} else if m.Has(f) {
			visit(m.Get(f).Message())
		}
	}
}

func utilityWalkDepth(m protoreflect.Message, depth int, visit func(protoreflect.Message, int) bool) error {
	if !m.IsValid() {
		return nil
	}
	if depth >= maxASTDepth {
		return fmt.Errorf("summary: nesting depth exceeds limit %d", maxASTDepth)
	}
	m = utilityUnwrap(m)
	if !visit(m, depth) {
		return nil
	}
	var err error
	utilityChildren(m, utilityWalkFields[string(m.Descriptor().Name())], func(child protoreflect.Message) {
		if err == nil {
			err = utilityWalkDepth(child, depth+1, visit)
		}
	})
	return err
}
