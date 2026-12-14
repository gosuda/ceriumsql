package join

import (
	"context"
	"errors"
	"io"

	"github.com/gosuda/supersql-alpha/internal/columnar"
	"github.com/gosuda/supersql-alpha/internal/dataplane/runtime"
	"github.com/gosuda/supersql-alpha/internal/model"
	"github.com/gosuda/supersql-alpha/internal/query/exec/expr"
	"github.com/gosuda/supersql-alpha/internal/query/ir"
)

func (c *cursor) readMarkLeft(ctx context.Context) error {
	if c.markEOF {
		return io.EOF
	}
	for c.markIndex >= c.markBatch.Rows() {
		if err := c.check(ctx); err != nil {
			return err
		}
		c.markBatch.Reset()
		c.markBatch.MaxRows = c.leftDemand
		err := c.left.Next(ctx, &c.markBatch)
		if err == io.EOF {
			c.markEOF = true
			input := c.left
			c.left = nil
			if err := input.Close(); err != nil {
				return err
			}
			return io.EOF
		}
		if err != nil {
			return err
		}
		if err := c.markBatch.Validate(max(c.markBatch.Length, c.leftDemand)); err != nil {
			return err
		}
		c.markIndex = 0
		if c.markBatch.Rows() == 0 {
			continue
		}
		if c.markBatch.Rows() > c.leftDemand || len(c.markBatch.Columns) != len(c.options.LeftLayouts) {
			return columnar.ErrInvalidBatch
		}
		for i, layout := range c.options.LeftLayouts {
			if !c.markBatch.Columns[i].MatchesLayout(layout) {
				return columnar.ErrValueLayout
			}
		}
	}
	lane := c.markBatch.Lane(c.markIndex)
	c.markIndex++
	if err := c.prepareRow(ctx, &c.markBatch, lane, Left, c.markRow); err != nil {
		return err
	}
	c.leftRow = c.markRow
	c.markReady = true
	return nil
}

func (c *cursor) initializeMark(ctx context.Context) error {
	err := c.readMarkLeft(ctx)
	if err == io.EOF {
		input := c.right
		c.right = nil
		return input.Close()
	}
	if err != nil {
		return err
	}
	c.partitions[0].right, err = c.newSpool(ctx, Right)
	if err != nil {
		return err
	}
	return c.consume(ctx, Right)
}

func (c *cursor) nextMark(ctx context.Context) error {
	if !c.markReady {
		if err := c.readMarkLeft(ctx); err != nil {
			return err
		}
	}
	if c.rightReader == nil {
		reader, err := c.partitions[0].right.Reader(ctx)
		if err != nil {
			return err
		}
		c.rightReader = reader
	} else if err := c.rightReader.Seek(ctx, 0); err != nil {
		return err
	}
	c.mark = model.BoolVal(c.options.MarkKind == ir.AllSubquery)
	if c.predicate == nil {
		for {
			if err := c.check(ctx); err != nil {
				return err
			}
			_, right, err := c.rightReader.NextRow(ctx)
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			truth, err := c.markKeys(ctx, c.leftRow, right)
			if err != nil {
				return err
			}
			c.accumulateMark(truth)
		}
	} else {
		if err := c.evalMarkResidual(ctx); err != nil {
			return err
		}
	}
	c.mapRow(c.output, c.options.Output, c.leftRow, nil)
	c.markReady = false
	return nil
}

func (c *cursor) evalMarkResidual(ctx context.Context) error {
	for {
		if err := c.check(ctx); err != nil {
			return err
		}
		c.predicateBuilder.Reset()
		c.markKeyTruths = c.markKeyTruths[:0]
		hitEOF := false
		batchCap := c.residualBatchByteCap()
		for c.predicateBuilder.Rows() < c.predBatchLimit && (c.predicateBuilder.Rows() == 0 || c.predicateBuilder.AllocatedBytes() < batchCap) {
			if err := c.check(ctx); err != nil {
				return err
			}
			pos, right, err := c.rightReader.NextRow(ctx)
			if err == io.EOF {
				hitEOF = true
				break
			}
			if err != nil {
				return err
			}
			keyTruth, err := c.markKeys(ctx, c.leftRow, right)
			if err != nil {
				return err
			}
			c.mapRow(c.predicateRow, c.options.ResidualInputs, c.leftRow, right)
			appendErr := c.predicateBuilder.Append(ctx, c.predicateRow)
			clear(c.predicateRow)
			if (errors.Is(appendErr, columnar.ErrBatchBudget) || errors.Is(appendErr, runtime.ErrBudget)) && c.predicateBuilder.Rows() > 0 {
				if seekErr := c.rightReader.Seek(ctx, pos); seekErr != nil {
					return seekErr
				}
				break
			}
			if appendErr != nil {
				return appendErr
			}
			c.markKeyTruths = append(c.markKeyTruths, keyTruth)
		}
		if len(c.markKeyTruths) > 0 {
			if err := c.applyMarkResidualBatch(ctx); err != nil {
				return err
			}
		}
		if hitEOF {
			return c.check(ctx)
		}
	}
}

func (c *cursor) applyMarkResidualBatch(ctx context.Context) error {
	var input, out columnar.Batch
	defer input.Reset()
	defer out.Reset()
	if err := c.predicateBuilder.Publish(&input); err != nil {
		return err
	}
	if err := c.predicate.Eval(ctx, &input, c.options.Parameters, &out, expr.Direct); err != nil {
		return err
	}
	col := &out.Columns[0]
	for i, keyTruth := range c.markKeyTruths {
		lane := out.Lane(i)
		predTruth := model.NullVal(model.TypeBoolean)
		if !col.IsNull(lane) {
			predTruth = model.BoolVal(col.Int64[col.ValueIndex(lane)] != 0)
		}
		c.accumulateMark(andTruth(keyTruth, predTruth))
	}
	return nil
}
