package builtin

import (
	"context"
	"math"
	"strconv"

	"gosuda.org/ceriumsql/internal/model"
)

func compileRegclassCodec(signature Signature) scalarKernel {
	switch signature.ID {
	case 2218:
		return func(ctx context.Context, args []model.Value, budget CallBudget) (model.Value, error) {
			if err := ctx.Err(); err != nil {
				return model.Value{}, err
			}
			text := args[0].StrVal
			oid, isOID, err := ParseRelationOID(ctx, text, budget.MemoryBytes)
			if err != nil {
				return model.Value{}, err
			}
			if isOID {
				return model.Int64Val(int64(oid)), nil
			}
			if budget.Relations == nil {
				return model.Value{}, sqlError("55000", "relation runtime is unavailable")
			}
			oid, err = budget.Relations.ResolveRelation(ctx, text, budget.MemoryBytes)
			if err != nil {
				return model.Value{}, err
			}
			return model.Int64Val(int64(oid)), nil
		}
	case 2219:
		return func(ctx context.Context, args []model.Value, budget CallBudget) (model.Value, error) {
			if err := ctx.Err(); err != nil {
				return model.Value{}, err
			}
			if args[0].IntVal < 0 || args[0].IntVal > math.MaxUint32 {
				return model.Value{}, sqlError("22003", "relation OID out of range")
			}
			oid := model.OID(args[0].IntVal)
			if budget.Relations != nil {
				text, err := budget.Relations.RelationName(ctx, oid, uint64(budget.OutputBytes))
				if err != nil {
					return model.Value{}, err
				}
				return model.StringVal(text), nil
			}
			var text string
			if oid == 0 {
				text = "-"
			} else {
				text = strconv.FormatUint(uint64(oid), 10)
			}
			if int64(len(text)) > budget.OutputBytes {
				return model.Value{}, sqlError("54000", "relation name exceeds budget")
			}
			return model.StringVal(text), nil
		}
	default:
		return nil
	}
}

// ParseRelationOID recognizes only PostgreSQL's unpadded decimal form or "-".
// Non-numeric input belongs to qualified-name resolution, including whitespace.
func ParseRelationOID(ctx context.Context, text string, maxBytes uint64) (model.OID, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	if uint64(len(text)) > maxBytes {
		return 0, false, sqlError("54000", "relation reference exceeds budget")
	}
	if text == "-" {
		return 0, true, nil
	}
	if text == "" {
		return 0, false, nil
	}
	var value uint32
	overflow := false
	for i := range len(text) {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, false, err
			}
		}
		if text[i] < '0' || text[i] > '9' {
			return 0, false, nil
		}
		digit := uint32(text[i] - '0')
		if value > (math.MaxUint32-digit)/10 {
			overflow = true
		}
		if !overflow {
			value = value*10 + digit
		}
	}
	if overflow {
		return 0, true, sqlError("22003", "OID out of range")
	}
	return model.OID(value), true, nil
}
