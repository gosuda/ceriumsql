package builtin

import (
	"bytes"
	"context"
	"math"
	"sort"
	"strings"
	"unsafe"

	"github.com/gosuda/supersql-alpha/internal/model"
)

type tsMatchSpan struct{ start, end int }

func tsVectorInternalSize(vector []tsLexeme) int {
	size := 8 + len(vector)*4
	data := 0
	for _, lexeme := range vector {
		data += len(lexeme.text)
		if len(lexeme.positions) != 0 {
			if data&1 != 0 {
				data++
			}
			data += 2 + len(lexeme.positions)*2
		}
	}
	return size + data
}

func findTSLexemes(vector []tsLexeme, value *tsQueryNode) []tsLexeme {
	index := sort.Search(len(vector), func(i int) bool { return bytes.Compare([]byte(vector[i].text), []byte(value.word)) >= 0 })
	if !value.prefix {
		if index < len(vector) && vector[index].text == value.word {
			return vector[index : index+1]
		}
		return nil
	}
	end := index
	for end < len(vector) && strings.HasPrefix(vector[end].text, value.word) {
		end++
	}
	return vector[index:end]
}

func matchTSValue(vector []tsLexeme, value *tsQueryNode) bool {
	for _, lexeme := range findTSLexemes(vector, value) {
		if value.weight == 0 {
			return true
		}
		for _, position := range lexeme.positions {
			if value.weight&(1<<tsPositionWeight(position)) != 0 {
				return true
			}
		}
	}
	return false
}

const (
	tsMaxMatchWork     int64  = 4_000_000
	tsMaxMatchMemBytes uint64 = 16 << 20
	tsDefaultMatchMem  uint64 = 4 << 20
	tsMaxUniverseSpan  int    = 1 << 17
)

type tsMatchState struct {
	ctx      context.Context
	memUsed  uint64
	memLimit uint64
	work     int64
	maxWork  int64
}

func newTSMatchState(ctx context.Context, budget CallBudget) tsMatchState {
	memLimit := budget.MemoryBytes
	if memLimit == 0 && budget.OutputBytes == 0 && budget.Allocator == nil {
		memLimit = tsDefaultMatchMem
	} else if memLimit == 0 && budget.OutputBytes > 0 {
		memLimit = uint64(budget.OutputBytes)
	}
	if memLimit > tsMaxMatchMemBytes {
		memLimit = tsMaxMatchMemBytes
	}
	return tsMatchState{
		ctx:      ctx,
		memLimit: memLimit,
		maxWork:  tsMaxMatchWork,
	}
}

func (s *tsMatchState) step(n int64) error {
	prev := s.work
	s.work += n
	if s.work > s.maxWork {
		return sqlError("54000", "full-text search evaluation limit exceeded")
	}
	if (prev>>10) != (s.work>>10) || prev == 0 {
		return s.ctx.Err()
	}
	return nil
}

func (s *tsMatchState) reserveBytes(bytes uint64) error {
	if bytes == 0 {
		return nil
	}
	if bytes > s.memLimit || s.memUsed > s.memLimit-bytes {
		return sqlError("54000", "full-text search memory budget exceeded")
	}
	s.memUsed += bytes
	return nil
}

func (s *tsMatchState) reserveSpans(count int) error {
	if count <= 0 {
		return nil
	}
	return s.reserveBytes(uint64(count) * uint64(unsafe.Sizeof(tsMatchSpan{})))
}

func tsValueSpans(state *tsMatchState, vector []tsLexeme, value *tsQueryNode) ([]tsMatchSpan, error) {
	if err := state.step(1); err != nil {
		return nil, err
	}
	spans := make([]tsMatchSpan, 0)
	for _, lexeme := range findTSLexemes(vector, value) {
		for _, position := range lexeme.positions {
			if err := state.step(1); err != nil {
				return nil, err
			}
			if value.weight == 0 || value.weight&(1<<tsPositionWeight(position)) != 0 {
				if err := state.reserveSpans(1); err != nil {
					return nil, err
				}
				p := tsPositionNumber(position)
				spans = append(spans, tsMatchSpan{start: p, end: p})
			}
		}
	}
	return compactTSSpans(spans), nil
}

func compactTSSpans(spans []tsMatchSpan) []tsMatchSpan {
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].start != spans[j].start {
			return spans[i].start < spans[j].start
		}
		return spans[i].end < spans[j].end
	})
	out := spans[:0]
	for _, span := range spans {
		if len(out) == 0 || out[len(out)-1] != span {
			out = append(out, span)
		}
	}
	return out
}

func maxTSVectorPosition(vector []tsLexeme) int {
	maximum := 0
	for _, lexeme := range vector {
		if n := len(lexeme.positions); n != 0 {
			maximum = max(maximum, tsPositionNumber(lexeme.positions[n-1]))
		}
	}
	return maximum
}

func tsQuerySpans(state *tsMatchState, vector []tsLexeme, node *tsQueryNode, universe int) ([]tsMatchSpan, error) {
	if node == nil {
		return nil, nil
	}
	if err := state.step(1); err != nil {
		return nil, err
	}
	if node.kind == tsQueryValue {
		return tsValueSpans(state, vector, node)
	}
	if node.op == tsQueryNot {
		excluded, err := tsQuerySpans(state, vector, node.right, universe)
		if err != nil {
			return nil, err
		}
		excludedCount := 0
		for _, span := range excluded {
			if span.start == span.end && span.start >= 1 && span.start <= universe {
				excludedCount++
			}
		}
		outLen := max(universe-excludedCount, 0)
		if err := state.reserveSpans(outLen); err != nil {
			return nil, err
		}
		out := make([]tsMatchSpan, 0, outLen)
		ei := 0
		for position := 1; position <= universe; position++ {
			if err := state.step(1); err != nil {
				return nil, err
			}
			for ei < len(excluded) && (excluded[ei].start != excluded[ei].end || excluded[ei].start < position) {
				ei++
			}
			if ei < len(excluded) && excluded[ei].start == position && excluded[ei].end == position {
				continue
			}
			out = append(out, tsMatchSpan{start: position, end: position})
		}
		return out, nil
	}
	switch node.op {
	case tsQueryOr:
		left, err := tsQuerySpans(state, vector, node.left, universe)
		if err != nil {
			return nil, err
		}
		right, err := tsQuerySpans(state, vector, node.right, universe)
		if err != nil {
			return nil, err
		}
		return compactTSSpans(append(left, right...)), nil
	case tsQueryAnd:
		okL, err := matchTSQueryNode(state, vector, node.left, universe)
		if err != nil || !okL {
			return nil, err
		}
		okR, err := matchTSQueryNode(state, vector, node.right, universe)
		if err != nil || !okR {
			return nil, err
		}
		left, err := tsQuerySpans(state, vector, node.left, universe)
		if err != nil {
			return nil, err
		}
		right, err := tsQuerySpans(state, vector, node.right, universe)
		if err != nil {
			return nil, err
		}
		return compactTSSpans(append(left, right...)), nil
	case tsQueryPhrase:
		left, err := tsQuerySpans(state, vector, node.left, universe)
		if err != nil || len(left) == 0 {
			return nil, err
		}
		right, err := tsQuerySpans(state, vector, node.right, universe)
		if err != nil || len(right) == 0 {
			return nil, err
		}
		sort.Slice(left, func(a, b int) bool {
			if left[a].end != left[b].end {
				return left[a].end < left[b].end
			}
			return left[a].start < left[b].start
		})
		dist := int(node.distance)
		var out []tsMatchSpan
		i, j := 0, 0
		for i < len(left) && j < len(right) {
			if err := state.step(1); err != nil {
				return nil, err
			}
			target := left[i].end + dist
			if target < right[j].start {
				i++
				continue
			}
			if target > right[j].start {
				j++
				continue
			}
			iEnd := i + 1
			for iEnd < len(left) && left[iEnd].end == left[i].end {
				iEnd++
			}
			jEnd := j + 1
			for jEnd < len(right) && right[jEnd].start == right[j].start {
				jEnd++
			}
			for a := i; a < iEnd; a++ {
				for b := j; b < jEnd; b++ {
					if err := state.step(1); err != nil {
						return nil, err
					}
					if err := state.reserveSpans(1); err != nil {
						return nil, err
					}
					out = append(out, tsMatchSpan{start: left[a].start, end: right[b].end})
				}
			}
			i, j = iEnd, jEnd
		}
		return compactTSSpans(out), nil
	default:
		return nil, nil
	}
}

func matchTSQueryNode(state *tsMatchState, vector []tsLexeme, node *tsQueryNode, universe int) (bool, error) {
	if node == nil {
		return false, nil
	}
	if err := state.step(1); err != nil {
		return false, err
	}
	if node.kind == tsQueryValue {
		return matchTSValue(vector, node), nil
	}
	switch node.op {
	case tsQueryNot:
		matched, err := matchTSQueryNode(state, vector, node.right, universe)
		return !matched, err
	case tsQueryAnd:
		left, err := matchTSQueryNode(state, vector, node.left, universe)
		if err != nil || !left {
			return false, err
		}
		return matchTSQueryNode(state, vector, node.right, universe)
	case tsQueryOr:
		left, err := matchTSQueryNode(state, vector, node.left, universe)
		if err != nil || left {
			return left, err
		}
		return matchTSQueryNode(state, vector, node.right, universe)
	case tsQueryPhrase:
		spans, err := tsQuerySpans(state, vector, node, universe)
		return len(spans) != 0, err
	default:
		return false, nil
	}
}

func matchTSQuery(ctx context.Context, vector []tsLexeme, query *tsQueryNode, budget CallBudget) (bool, error) {
	if query == nil {
		return false, ctx.Err()
	}
	state := newTSMatchState(ctx, budget)
	width := tsMaxQueryWidth(query)
	universe := max(1, maxTSVectorPosition(vector)+width)
	if universe > tsMaxUniverseSpan {
		universe = tsMaxUniverseSpan
	}
	return matchTSQueryNode(&state, vector, query, universe)
}

func tsMaxQueryWidth(node *tsQueryNode) int {
	if node == nil || node.kind == tsQueryValue {
		return 1
	}
	if node.op == tsQueryNot {
		return tsMaxQueryWidth(node.right)
	}
	if node.op == tsQueryPhrase {
		total := tsMaxQueryWidth(node.left) + int(node.distance) + tsMaxQueryWidth(node.right)
		if total > tsMaxUniverseSpan {
			return tsMaxUniverseSpan
		}
		return total
	}
	return max(tsMaxQueryWidth(node.left), tsMaxQueryWidth(node.right))
}

func tsQueryOperands(root *tsQueryNode) []*tsQueryNode {
	values := make([]*tsQueryNode, 0)
	var visit func(*tsQueryNode)
	visit = func(node *tsQueryNode) {
		if node == nil {
			return
		}
		if node.kind == tsQueryValue {
			values = append(values, node)
			return
		}
		visit(node.left)
		visit(node.right)
	}
	visit(root)
	sort.Slice(values, func(i, j int) bool { return bytes.Compare([]byte(values[i].word), []byte(values[j].word)) < 0 })
	out := values[:0]
	for _, value := range values {
		if len(out) == 0 || out[len(out)-1].word != value.word {
			out = append(out, value)
		}
	}
	return out
}

func tsRankWeights(value *model.Value) ([4]float64, error) {
	weights := [4]float64{0.1, 0.2, 0.4, 1.0}
	if value == nil {
		return weights, nil
	}
	if len(value.ArrayVal) < 4 {
		return weights, sqlError("2202E", "array of weight is too short")
	}
	for i := range 4 {
		if value.ArrayVal[i].IsNull {
			return weights, sqlError("22004", "array of weight must not contain nulls")
		}
		weight := value.ArrayVal[i].FloatVal
		if math.IsNaN(weight) || weight < 0 || weight > 1 {
			return weights, sqlError("22023", "weight out of range")
		}
		weights[i] = weight
	}
	return weights, nil
}

func tsVectorDocumentLength(vector []tsLexeme) int {
	length := 0
	for _, lexeme := range vector {
		if len(lexeme.positions) == 0 {
			length++
		} else {
			length += len(lexeme.positions)
		}
	}
	return length
}

func tsWordDistance(distance int) float64 {
	if distance > 100 {
		return 1e-30
	}
	return 1.0 / (1.005 + 0.05*math.Exp(float64(distance)/1.5-2))
}

func tsRank(ctx context.Context, vector []tsLexeme, query *tsQueryNode, weights [4]float64, normalization int, budget CallBudget) (float64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(vector) == 0 || query == nil {
		return 0, nil
	}
	state := newTSMatchState(ctx, budget)
	operands := tsQueryOperands(query)
	if query.kind == tsQueryOp && (query.op == tsQueryAnd || query.op == tsQueryPhrase) && len(operands) >= 2 {
		found := make([][]tsPosition, len(operands))
		stripped := make([]bool, len(operands))
		rank := -1.0
		for i, operand := range operands {
			for _, lexeme := range findTSLexemes(vector, operand) {
				positions := lexeme.positions
				stripped[i] = len(positions) == 0
				if stripped[i] {
					positions = []tsPosition{makeTSPosition(tsMaxPosition-1, 0)}
				}
				found[i] = positions
				for previous := 0; previous < i; previous++ {
					for _, left := range found[previous] {
						for _, right := range positions {
							if err := state.step(1); err != nil {
								return 0, err
							}
							distance := tsPositionNumber(left) - tsPositionNumber(right)
							if distance < 0 {
								distance = -distance
							}
							if distance == 0 && (stripped[i] || stripped[previous]) {
								distance = tsMaxPosition
							}
							if distance == 0 {
								continue
							}
							current := math.Sqrt(weights[tsPositionWeight(left)] * weights[tsPositionWeight(right)] * tsWordDistance(distance))
							if rank < 0 {
								rank = current
							} else {
								rank = 1 - (1-rank)*(1-current)
							}
						}
					}
				}
			}
		}
		if rank < 0 {
			rank = 1e-20
		}
		return normalizeTSRank(rank, vector, normalization, 0, 0), nil
	}
	rank := 0.0
	for _, operand := range operands {
		for _, lexeme := range findTSLexemes(vector, operand) {
			positions := lexeme.positions
			if len(positions) == 0 {
				positions = []tsPosition{0}
			}
			lexemeRank, maximum, maximumIndex := 0.0, -1.0, 0
			for i, position := range positions {
				if err := state.step(1); err != nil {
					return 0, err
				}
				weight := weights[tsPositionWeight(position)]
				lexemeRank += weight / float64((i+1)*(i+1))
				if weight > maximum {
					maximum, maximumIndex = weight, i
				}
			}
			rank += (maximum + lexemeRank - maximum/float64((maximumIndex+1)*(maximumIndex+1))) / 1.64493406685
		}
	}
	if len(operands) != 0 {
		rank /= float64(len(operands))
	}
	return normalizeTSRank(rank, vector, normalization, 0, 0), nil
}

func normalizeTSRank(rank float64, vector []tsLexeme, method, extents int, distance float64) float64 {
	length := tsVectorDocumentLength(vector)
	if method&1 != 0 && len(vector) > 0 {
		rank /= math.Log2(float64(length + 1))
	}
	if method&2 != 0 && length > 0 {
		rank /= float64(length)
	}
	if method&4 != 0 && extents > 0 && distance > 0 {
		rank /= float64(extents) / distance
	}
	if method&8 != 0 && len(vector) > 0 {
		rank /= float64(len(vector))
	}
	if method&16 != 0 && len(vector) > 0 {
		rank /= math.Log2(float64(len(vector) + 1))
	}
	if method&32 != 0 {
		rank /= rank + 1
	}
	return rank
}

func tsRankCD(ctx context.Context, vector []tsLexeme, query *tsQueryNode, weights [4]float64, normalization int, budget CallBudget) (float64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if len(vector) == 0 || query == nil {
		return 0, nil
	}
	state := newTSMatchState(ctx, budget)
	type occurrence struct {
		position int
		weight   int
		word     string
	}
	occSize := uint64(unsafe.Sizeof(occurrence{}))
	occurrences := make([]occurrence, 0)
	for _, operand := range tsQueryOperands(query) {
		for _, lexeme := range findTSLexemes(vector, operand) {
			for _, position := range lexeme.positions {
				if err := state.step(1); err != nil {
					return 0, err
				}
				if operand.weight == 0 || operand.weight&(1<<tsPositionWeight(position)) != 0 {
					if err := state.reserveBytes(occSize); err != nil {
						return 0, err
					}
					occurrences = append(occurrences, occurrence{tsPositionNumber(position), tsPositionWeight(position), operand.word})
				}
			}
		}
	}
	if len(occurrences) == 0 {
		return 0, nil
	}
	sort.Slice(occurrences, func(i, j int) bool {
		if occurrences[i].position != occurrences[j].position {
			return occurrences[i].position < occurrences[j].position
		}
		return occurrences[i].word < occurrences[j].word
	})
	needed := tsQueryValues(query)
	rank, previous, extents, sumDistance := 0.0, 0.0, 0, 0.0
	seen := make(map[string]struct{}, len(needed))
	for start := 0; start < len(occurrences); start++ {
		clear(seen)
		end := start
		for ; end < len(occurrences); end++ {
			if err := state.step(1); err != nil {
				return 0, err
			}
			seen[occurrences[end].word] = struct{}{}
			if len(seen) == len(needed) {
				break
			}
		}
		if end == len(occurrences) {
			break
		}
		inverse := 0.0
		for i := start; i <= end; i++ {
			weight := weights[occurrences[i].weight]
			if weight == 0 {
				inverse = math.Inf(1)
				break
			}
			inverse += 1 / weight
		}
		if inverse != 0 && !math.IsInf(inverse, 1) {
			noise := (occurrences[end].position - occurrences[start].position) - (end - start)
			if noise < 0 {
				noise = (end - start) / 2
			}
			rank += float64(end-start+1) / inverse / float64(1+noise)
		}
		center := float64(occurrences[end].position+occurrences[start].position) / 2
		if extents > 0 && center > previous {
			sumDistance += 1 / (center - previous)
		}
		previous = center
		extents++
	}
	return normalizeTSRank(rank, vector, normalization, extents, sumDistance), nil
}

func validateFullTextValue(ctx context.Context, id model.TypeID, value []byte) error {
	if id == 3614 {
		_, err := decodeTSVector(ctx, value)
		return err
	}
	if id == 3615 {
		_, _, err := decodeTSQuery(ctx, value)
		return err
	}
	return nil
}
