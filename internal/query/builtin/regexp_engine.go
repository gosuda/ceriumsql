package builtin

import (
	"context"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/gosuda/supersql-alpha/internal/columnar"
)

type regexpSyntax uint8

const (
	regexpARE regexpSyntax = iota
	regexpERE
	regexpBRE
	regexpQuote
)

type regexpFlags struct {
	syntax           regexpSyntax
	ignoreCase       bool
	newlineSensitive bool
	newlineAnchors   bool
	expanded         bool
	global           bool
}

type regexpPreference uint8

const (
	regexpNoPreference regexpPreference = iota
	regexpLongest
	regexpShortest
)

type regexpNodeKind uint8

const (
	regexpEmpty regexpNodeKind = iota
	regexpLiteral
	regexpDot
	regexpClassNode
	regexpConcat
	regexpAlternate
	regexpRepeat
	regexpCapture
	regexpBackref
	regexpBegin
	regexpEnd
	regexpStringBegin
	regexpStringEnd
	regexpWordBegin
	regexpWordEnd
	regexpWordBoundary
	regexpNotWordBoundary
	regexpLookAhead
	regexpNegativeLookAhead
	regexpLookBehind
	regexpNegativeLookBehind
)

type regexpRuneRange struct {
	first rune
	last  rune
}

type regexpClassKind uint8

const (
	regexpClassLiteral regexpClassKind = iota
	regexpClassRange
	regexpClassAlnum
	regexpClassAlpha
	regexpClassASCII
	regexpClassBlank
	regexpClassControl
	regexpClassDigit
	regexpClassGraph
	regexpClassLower
	regexpClassPrint
	regexpClassPunct
	regexpClassSpace
	regexpClassUpper
	regexpClassWord
	regexpClassXDigit
)

type regexpClassTerm struct {
	kind     regexpClassKind
	value    rune
	rangeVal regexpRuneRange
	negated  bool
}

type regexpClass struct {
	negated bool
	terms   []regexpClassTerm
}

type regexpNode struct {
	kind       regexpNodeKind
	children   []int
	character  rune
	class      regexpClass
	minimum    int
	maximum    int
	group      int
	preference regexpPreference
}

type regexpProgram struct {
	nodes              []regexpNode
	root               int
	groups             int
	preferences        []regexpPreference
	flags              regexpFlags
	ownedBytes         uint64
	hasBackref         bool
	inMultiGroupRepeat []bool
	re2                *regexp.Regexp
}

type regexpSpan struct {
	start int
	end   int
	valid bool
}

type regexpMatch struct {
	spans []regexpSpan
}

type regexpState struct {
	position int
	spans    []regexpSpan
}

const (
	regexpMaxWorkCap            uint64 = 1_000_000
	regexpMaxEvalDepth          int    = 512
	regexpCacheCap              int    = 512
	regexpCacheMaxPattern       int    = 4096
	regexpCacheMaxOwned         uint64 = 64 << 10
	regexpMaxRE2PatternBytes    int    = 16 << 10
	regexpMaxRE2ExpandedCost    uint64 = 4096
	maxPooledRegexpScratchRunes int    = 16 << 10
)

type regexpRuntime struct {
	ctx        context.Context
	limit      uint64
	baseBytes  uint64
	liveBytes  uint64
	claimBytes uint64
	stateWidth uint64
	maxStates  int
	maxWork    uint64
	work       uint64
	evalDepth  int
	claim      columnar.Allocation
}

func newRegexpRuntime(ctx context.Context, limit uint64, allocator columnar.Allocator) (*regexpRuntime, error) {
	return newRegexpRuntimeWithBase(ctx, limit, allocator, 512)
}

func newRegexpRuntimeWithBase(ctx context.Context, limit uint64, allocator columnar.Allocator, base uint64) (*regexpRuntime, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if base < 512 {
		base = 512
	}
	if limit < base {
		return nil, sqlError("54000", "regular expression exceeded memory budget")
	}
	var claim columnar.Allocation
	var err error
	if allocator != nil {
		claim, err = allocator.Reserve(base)
		if err != nil {
			return nil, err
		}
	}
	work := regexpMaxWorkCap
	if limit < regexpMaxWorkCap/32 {
		work = limit * 32
	}
	return &regexpRuntime{ctx: ctx, limit: limit, baseBytes: base, claimBytes: base, stateWidth: 120, maxStates: 1, maxWork: work, claim: claim}, nil
}

func regexpInputBytes(limit uint64, text, pattern string) (uint64, error) {
	needed := uint64(512)
	if limit < needed {
		return 0, sqlError("54000", "regular expression exceeded memory budget")
	}
	if uint64(len(text)) > (limit-needed)/16 {
		return 0, sqlError("54000", "regular expression exceeded memory budget")
	}
	needed += uint64(len(text)) * 16
	if uint64(len(pattern)) > (limit-needed)/256 {
		return 0, sqlError("54000", "regular expression exceeded memory budget")
	}
	needed += uint64(len(pattern)) * 256
	return needed, nil
}

func (runtime *regexpRuntime) close() {
	if runtime.claim != nil {
		runtime.claim.Release()
		runtime.claim = nil
	}
	runtime.claimBytes = 0
	runtime.liveBytes = 0
}

func (runtime *regexpRuntime) grow(bytes uint64) error {
	if bytes > runtime.limit {
		return sqlError("54000", "regular expression exceeded memory budget")
	}
	if bytes <= runtime.claimBytes {
		return nil
	}
	target := min(runtime.limit, max(bytes, runtime.claimBytes*2))
	if runtime.claim != nil {
		if err := runtime.claim.Resize(target); err != nil {
			if target == bytes {
				return err
			}
			if err := runtime.claim.Resize(bytes); err != nil {
				return err
			}
			target = bytes
		}
	}
	runtime.claimBytes = target
	return nil
}

func (runtime *regexpRuntime) bindInput(text, pattern string) error {
	needed, err := regexpInputBytes(runtime.limit, text, pattern)
	if err != nil {
		return err
	}
	if err := runtime.grow(needed); err != nil {
		return err
	}
	runtime.baseBytes = needed
	return nil
}

func (runtime *regexpRuntime) bindGroups(groups int) {
	runtime.stateWidth = uint64(96) + uint64(groups+1)*uint64(24)
	available := runtime.limit - runtime.baseBytes
	states := available / (runtime.stateWidth * 4)
	if states > uint64(math.MaxInt) {
		states = uint64(math.MaxInt)
	}
	runtime.maxStates = int(max(states, 1))
}

func (runtime *regexpRuntime) tick() error {
	runtime.work++
	if runtime.work > runtime.maxWork {
		return sqlError("54000", "regular expression exceeded work budget")
	}
	if runtime.work&1023 == 0 {
		return runtime.ctx.Err()
	}
	return nil
}

func (runtime *regexpRuntime) acquireStates(count int) error {
	if count <= 0 {
		return nil
	}
	add := uint64(count) * runtime.stateWidth
	if add > runtime.limit || runtime.baseBytes > runtime.limit-add || runtime.liveBytes > runtime.limit-runtime.baseBytes-add {
		return sqlError("54000", "regular expression exceeded memory budget")
	}
	runtime.liveBytes += add
	return runtime.grow(runtime.baseBytes + runtime.liveBytes)
}

func (runtime *regexpRuntime) releaseStates(count int) {
	if count <= 0 {
		return
	}
	sub := uint64(count) * runtime.stateWidth
	if sub >= runtime.liveBytes {
		runtime.liveBytes = 0
	} else {
		runtime.liveBytes -= sub
	}
}

func (runtime *regexpRuntime) appendState(states []regexpState, state regexpState) ([]regexpState, error) {
	if len(states) >= runtime.maxStates {
		return nil, sqlError("54000", "regular expression exceeded memory budget")
	}
	if err := runtime.acquireStates(1); err != nil {
		return nil, err
	}
	return append(states, state), nil
}

type regexpEvalScratch struct {
	runes   []rune
	offsets []int
}

var regexpScratchPool = sync.Pool{
	New: func() any {
		return &regexpEvalScratch{}
	},
}

func acquireRegexpScratch(ctx context.Context, value string) (*regexpEvalScratch, error) {
	scratch := regexpScratchPool.Get().(*regexpEvalScratch)
	scratch.runes = scratch.runes[:0]
	scratch.offsets = scratch.offsets[:0]
	for at := 0; at < len(value); {
		if at&4095 == 0 {
			if err := ctx.Err(); err != nil {
				releaseRegexpScratch(scratch)
				return nil, err
			}
		}
		character, width := utf8.DecodeRuneInString(value[at:])
		if (character == utf8.RuneError && width == 1) || character == 0 {
			releaseRegexpScratch(scratch)
			return nil, sqlError("22021", "invalid UTF8 text datum")
		}
		scratch.offsets = append(scratch.offsets, at)
		scratch.runes = append(scratch.runes, character)
		at += width
	}
	scratch.offsets = append(scratch.offsets, len(value))
	return scratch, nil
}

func releaseRegexpScratch(scratch *regexpEvalScratch) {
	if scratch == nil {
		return
	}
	if cap(scratch.runes) > maxPooledRegexpScratchRunes || cap(scratch.offsets) > maxPooledRegexpScratchRunes+1 {
		return
	}
	scratch.runes = scratch.runes[:0]
	scratch.offsets = scratch.offsets[:0]
	regexpScratchPool.Put(scratch)
}

func validateRegexpText(ctx context.Context, value string) error {
	for at := 0; at < len(value); {
		if at&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		b := value[at]
		if b == 0 {
			return sqlError("22021", "invalid UTF8 text datum")
		}
		if b < utf8.RuneSelf {
			at++
			continue
		}
		character, width := utf8.DecodeRuneInString(value[at:])
		if character == utf8.RuneError && width == 1 {
			return sqlError("22021", "invalid UTF8 text datum")
		}
		at += width
	}
	return ctx.Err()
}

type regexpCacheKey struct {
	pattern string
	flags   regexpFlags
}

type regexpCacheEntry struct {
	key       regexpCacheKey
	program   regexpProgram
	runeCount int
	used      atomic.Bool
}

type regexpProgramBoundedCache struct {
	mu    sync.RWMutex
	byKey map[regexpCacheKey]*regexpCacheEntry
	ring  []*regexpCacheEntry
	hand  int
}

var regexpProgramCache = regexpProgramBoundedCache{
	byKey: make(map[regexpCacheKey]*regexpCacheEntry),
}

func regexpMemoryFits(limit uint64, values ...string) error {
	used := uint64(512)
	if used > limit {
		return sqlError("54000", "regular expression exceeded memory budget")
	}
	for _, value := range values {
		if uint64(len(value)) > (limit-used)/16 {
			return sqlError("54000", "regular expression exceeded memory budget")
		}
		used += uint64(len(value)) * 16
	}
	return nil
}

func parseRegexpFlags(flags string) (regexpFlags, error) {
	result := regexpFlags{syntax: regexpARE}
	for _, flag := range flags {
		switch flag {
		case 'b':
			result.syntax = regexpBRE
		case 'c':
			result.ignoreCase = false
		case 'e':
			result.syntax = regexpERE
		case 'g':
			result.global = true
		case 'i':
			result.ignoreCase = true
		case 'm', 'n':
			result.newlineSensitive = true
			result.newlineAnchors = true
		case 'p':
			result.newlineSensitive = true
			result.newlineAnchors = false
		case 'q':
			result.syntax = regexpQuote
		case 's':
			result.newlineSensitive = false
			result.newlineAnchors = false
		case 't':
			result.expanded = false
		case 'w':
			result.newlineSensitive = false
			result.newlineAnchors = true
		case 'x':
			result.expanded = true
		default:
			return regexpFlags{}, sqlError("22023", "invalid regular expression option: "+strconv.QuoteRune(flag))
		}
	}
	return result, nil
}

func rejectRegexpGlobal(function string, flags regexpFlags) error {
	if flags.global {
		return sqlError("22023", function+"() does not support the \"global\" option")
	}
	return nil
}

func decodeRegexpRunes(ctx context.Context, value string) ([]rune, []int, error) {
	runes := make([]rune, 0, utf8.RuneCountInString(value))
	offsets := make([]int, 0, cap(runes)+1)
	for at := 0; at < len(value); {
		if at&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
		}
		character, width := utf8.DecodeRuneInString(value[at:])
		if (character == utf8.RuneError && width == 1) || character == 0 {
			return nil, nil, sqlError("22021", "invalid UTF8 text datum")
		}
		offsets = append(offsets, at)
		runes = append(runes, character)
		at += width
	}
	offsets = append(offsets, len(value))
	return runes, offsets, nil
}

type regexpParser struct {
	ctx          context.Context
	input        []rune
	position     int
	flags        regexpFlags
	nodes        []regexpNode
	groups       int
	closedGroups []bool
	inLookaround int
	depth        int
	limit        uint64
}

func compileRegexp(ctx context.Context, pattern string, flags regexpFlags, limit uint64) (regexpProgram, error) {
	if err := ctx.Err(); err != nil {
		return regexpProgram{}, err
	}
	if err := regexpMemoryFits(limit, pattern); err != nil {
		return regexpProgram{}, err
	}
	keyFlags := flags
	keyFlags.global = false
	cacheable := len(pattern) <= regexpCacheMaxPattern
	var cacheKey regexpCacheKey
	if cacheable {
		cacheKey = regexpCacheKey{pattern: pattern, flags: keyFlags}
		regexpProgramCache.mu.RLock()
		cached := regexpProgramCache.byKey[cacheKey]
		regexpProgramCache.mu.RUnlock()
		if cached != nil {
			if !cached.used.Load() {
				cached.used.Store(true)
			}
			if uint64(cached.runeCount) > (limit-512)/256 || cached.program.ownedBytes > limit {
				return regexpProgram{}, sqlError("54000", "regular expression exceeded memory budget")
			}
			program := cached.program
			program.flags.global = flags.global
			return program, nil
		}
	}
	input, _, err := decodeRegexpRunes(ctx, pattern)
	if err != nil {
		return regexpProgram{}, err
	}
	if uint64(len(input)) > (limit-512)/256 {
		return regexpProgram{}, sqlError("54000", "regular expression exceeded memory budget")
	}
	parser := regexpParser{ctx: ctx, input: input, flags: keyFlags, limit: limit, closedGroups: []bool{false}}
	if err := parser.initialOptions(); err != nil {
		return regexpProgram{}, err
	}
	var program regexpProgram
	if parser.flags.syntax == regexpQuote {
		children := make([]int, 0, len(parser.input)-parser.position)
		for parser.position < len(parser.input) {
			children = append(children, parser.addNode(regexpNode{kind: regexpLiteral, character: parser.input[parser.position]}))
			parser.position++
		}
		root := parser.combine(regexpConcat, children)
		program, err = parser.program(root)
	} else {
		root, parseErr := parser.parseAlternation(false)
		if parseErr != nil {
			return regexpProgram{}, parseErr
		}
		parser.skipExpanded()
		if parser.position != len(parser.input) {
			return regexpProgram{}, regexpCompileError("parentheses () not balanced")
		}
		program, err = parser.program(root)
	}
	if err != nil {
		return regexpProgram{}, err
	}
	if cacheable && program.ownedBytes <= regexpCacheMaxOwned {
		regexpProgramCache.mu.Lock()
		if _, exists := regexpProgramCache.byKey[cacheKey]; !exists {
			entry := &regexpCacheEntry{
				key:       cacheKey,
				program:   program,
				runeCount: len(input),
			}
			entry.used.Store(true)
			if len(regexpProgramCache.ring) >= regexpCacheCap {
				for {
					victim := regexpProgramCache.ring[regexpProgramCache.hand]
					if !victim.used.Load() {
						delete(regexpProgramCache.byKey, victim.key)
						regexpProgramCache.ring[regexpProgramCache.hand] = entry
						regexpProgramCache.hand = (regexpProgramCache.hand + 1) % len(regexpProgramCache.ring)
						break
					}
					victim.used.Store(false)
					regexpProgramCache.hand = (regexpProgramCache.hand + 1) % len(regexpProgramCache.ring)
				}
			} else {
				regexpProgramCache.ring = append(regexpProgramCache.ring, entry)
			}
			regexpProgramCache.byKey[cacheKey] = entry
		}
		regexpProgramCache.mu.Unlock()
	}
	program.flags.global = flags.global
	return program, nil
}

func (parser *regexpParser) program(root int) (regexpProgram, error) {
	owned := uint64(256 + len(parser.nodes)*80 + len(parser.closedGroups))
	preferences := make([]regexpPreference, parser.groups+1)
	parser.capturePreferences(root, regexpNoPreference, preferences)
	for _, node := range parser.nodes {
		owned += uint64(len(node.children))*8 + uint64(len(node.class.terms))*32
	}
	if owned > parser.limit {
		return regexpProgram{}, sqlError("54000", "regular expression exceeded memory budget")
	}
	hasBackref := false
	captureCounts := make([]int, len(parser.nodes))
	var countCaptures func(int) int
	countCaptures = func(index int) int {
		node := parser.nodes[index]
		if node.kind == regexpBackref {
			hasBackref = true
		}
		total := 0
		if node.kind == regexpCapture {
			total = 1
		}
		for _, child := range node.children {
			total += countCaptures(child)
		}
		captureCounts[index] = total
		return total
	}
	countCaptures(root)
	inMultiGroupRepeat := make([]bool, len(parser.nodes))
	var markMultiGroup func(int, bool)
	markMultiGroup = func(index int, inside bool) {
		node := parser.nodes[index]
		nextInside := inside
		if node.kind == regexpRepeat && captureCounts[node.children[0]] > 1 {
			nextInside = true
		}
		inMultiGroupRepeat[index] = nextInside
		for _, child := range node.children {
			markMultiGroup(child, nextInside)
		}
	}
	markMultiGroup(root, false)
	var re2 *regexp.Regexp
	if !hasBackref {
		re2 = compileRegexpRE2(parser.nodes, root, parser.flags, parser.limit)
	}
	return regexpProgram{
		nodes:              parser.nodes,
		root:               root,
		groups:             parser.groups,
		preferences:        preferences,
		flags:              parser.flags,
		ownedBytes:         owned,
		hasBackref:         hasBackref,
		inMultiGroupRepeat: inMultiGroupRepeat,
		re2:                re2,
	}, nil
}

func estimateRE2ExpandedCost(nodes []regexpNode, index int, maxCost uint64) (uint64, bool) {
	if maxCost == 0 {
		return 0, false
	}
	node := nodes[index]
	switch node.kind {
	case regexpEmpty, regexpLiteral, regexpDot,
		regexpBegin, regexpEnd, regexpStringBegin, regexpStringEnd,
		regexpWordBoundary, regexpNotWordBoundary:
		return 1, true
	case regexpClassNode:
		cost := uint64(max(len(node.class.terms), 1))
		if cost > maxCost {
			return 0, false
		}
		return cost, true
	case regexpConcat, regexpAlternate:
		total := uint64(1)
		for _, child := range node.children {
			cost, ok := estimateRE2ExpandedCost(nodes, child, maxCost)
			if !ok || cost > maxCost-total {
				return 0, false
			}
			total += cost
		}
		return total, true
	case regexpCapture:
		return estimateRE2ExpandedCost(nodes, node.children[0], maxCost)
	case regexpRepeat:
		childCost, ok := estimateRE2ExpandedCost(nodes, node.children[0], maxCost)
		if !ok {
			return 0, false
		}
		var reps uint64
		if node.maximum >= 0 {
			reps = uint64(max(node.maximum, node.minimum))
			if reps == 0 {
				reps = 1
			}
		} else {
			reps = uint64(max(node.minimum, 1)) + 1
		}
		if childCost > maxCost/reps {
			return 0, false
		}
		total := childCost * reps
		if total >= maxCost {
			return 0, false
		}
		return total + 1, true
	default:
		return 0, false
	}
}

func compileRegexpRE2(nodes []regexpNode, root int, flags regexpFlags, limit uint64) *regexp.Regexp {
	maxCost := min(regexpMaxRE2ExpandedCost, limit/256)
	if _, ok := estimateRE2ExpandedCost(nodes, root, maxCost); !ok {
		return nil
	}
	var out strings.Builder
	switch {
	case !flags.newlineSensitive && !flags.newlineAnchors:
		out.WriteString("(?s-m)")
	case flags.newlineSensitive && flags.newlineAnchors:
		out.WriteString("(?m-s)")
	case flags.newlineSensitive && !flags.newlineAnchors:
		out.WriteString("(?-sm)")
	default:
		out.WriteString("(?sm)")
	}
	if !buildRE2Node(nodes, root, flags, &out) || out.Len() > regexpMaxRE2PatternBytes {
		return nil
	}
	compiled, err := regexp.Compile(out.String())
	if err != nil {
		return nil
	}
	return compiled
}

func writeRE2ClassRune(out *strings.Builder, r rune) {
	switch r {
	case '\\', ']', '[', '-', '^':
		out.WriteByte('\\')
		out.WriteRune(r)
	case '\n':
		out.WriteString(`\n`)
	case '\r':
		out.WriteString(`\r`)
	case '\t':
		out.WriteString(`\t`)
	default:
		out.WriteRune(r)
	}
}

func buildRE2Class(class regexpClass, flags regexpFlags, out *strings.Builder) bool {
	if len(class.terms) == 0 {
		return false
	}
	if len(class.terms) == 1 && !class.negated && class.terms[0].negated && class.terms[0].kind == regexpClassSpace {
		out.WriteString(`[^ \t-\r]`)
		return true
	}
	out.WriteByte('[')
	if class.negated {
		out.WriteByte('^')
	}
	for _, term := range class.terms {
		if out.Len() > regexpMaxRE2PatternBytes {
			return false
		}
		if term.negated {
			switch term.kind {
			case regexpClassDigit:
				out.WriteString(`\D`)
			case regexpClassWord:
				out.WriteString(`\W`)
			default:
				return false
			}
			continue
		}
		switch term.kind {
		case regexpClassLiteral:
			if flags.ignoreCase && ((term.value >= 'a' && term.value <= 'z') || (term.value >= 'A' && term.value <= 'Z')) {
				lower := regexpFold(term.value)
				upper := lower - ('a' - 'A')
				out.WriteRune(lower)
				out.WriteRune(upper)
			} else {
				writeRE2ClassRune(out, term.value)
			}
		case regexpClassRange:
			first, last := term.rangeVal.first, term.rangeVal.last
			if first > last {
				return false
			}
			writeRE2ClassRune(out, first)
			out.WriteByte('-')
			writeRE2ClassRune(out, last)
			if flags.ignoreCase {
				lo, hi := max(first, 'A'), min(last, 'Z')
				if lo <= hi {
					out.WriteRune(lo + ('a' - 'A'))
					out.WriteByte('-')
					out.WriteRune(hi + ('a' - 'A'))
				}
				lo, hi = max(first, 'a'), min(last, 'z')
				if lo <= hi {
					out.WriteRune(lo - ('a' - 'A'))
					out.WriteByte('-')
					out.WriteRune(hi - ('a' - 'A'))
				}
			}
		case regexpClassAlnum:
			out.WriteString("0-9A-Za-z")
		case regexpClassAlpha:
			out.WriteString("A-Za-z")
		case regexpClassASCII:
			out.WriteString(`\x00-\x7f`)
		case regexpClassBlank:
			out.WriteString(` \t`)
		case regexpClassControl:
			out.WriteString(`\x00-\x1f\x7f`)
		case regexpClassDigit:
			out.WriteString("0-9")
		case regexpClassGraph:
			out.WriteString(`\x21-\x7e`)
		case regexpClassLower:
			if flags.ignoreCase {
				out.WriteString("A-Za-z")
			} else {
				out.WriteString("a-z")
			}
		case regexpClassPrint:
			out.WriteString(`\x20-\x7e`)
		case regexpClassPunct:
			out.WriteString(`!"#$%&'()*+,\-./:;<=>?@\[\\\]\^_` + "`" + `{|}~`)
		case regexpClassSpace:
			out.WriteString(` \t-\r`)
		case regexpClassUpper:
			if flags.ignoreCase {
				out.WriteString("A-Za-z")
			} else {
				out.WriteString("A-Z")
			}
		case regexpClassWord:
			out.WriteString(`\w`)
		case regexpClassXDigit:
			out.WriteString("0-9A-Fa-f")
		default:
			return false
		}
	}
	if class.negated && flags.newlineSensitive {
		out.WriteString(`\n`)
	}
	out.WriteByte(']')
	return true
}

func buildRE2Node(nodes []regexpNode, index int, flags regexpFlags, out *strings.Builder) bool {
	if out.Len() > regexpMaxRE2PatternBytes {
		return false
	}
	node := nodes[index]
	switch node.kind {
	case regexpEmpty:
		out.WriteString("(?:)")
		return true
	case regexpLiteral:
		if flags.ignoreCase && ((node.character >= 'a' && node.character <= 'z') || (node.character >= 'A' && node.character <= 'Z')) {
			lower := regexpFold(node.character)
			upper := lower - ('a' - 'A')
			out.WriteByte('[')
			out.WriteRune(lower)
			out.WriteRune(upper)
			out.WriteByte(']')
			return true
		}
		out.WriteString(regexp.QuoteMeta(string(node.character)))
		return true
	case regexpDot:
		out.WriteByte('.')
		return true
	case regexpClassNode:
		return buildRE2Class(node.class, flags, out)
	case regexpConcat:
		out.WriteString("(?:")
		for _, child := range node.children {
			if !buildRE2Node(nodes, child, flags, out) {
				return false
			}
		}
		out.WriteByte(')')
		return true
	case regexpAlternate:
		out.WriteString("(?:")
		for i, child := range node.children {
			if i > 0 {
				out.WriteByte('|')
			}
			if !buildRE2Node(nodes, child, flags, out) {
				return false
			}
		}
		out.WriteByte(')')
		return true
	case regexpRepeat:
		if node.minimum > 1000 || node.maximum > 1000 {
			return false
		}
		out.WriteString("(?:")
		if !buildRE2Node(nodes, node.children[0], flags, out) {
			return false
		}
		out.WriteByte(')')
		switch {
		case node.minimum == 0 && node.maximum < 0:
			out.WriteByte('*')
		case node.minimum == 1 && node.maximum < 0:
			out.WriteByte('+')
		case node.minimum == 0 && node.maximum == 1:
			out.WriteByte('?')
		case node.maximum < 0:
			out.WriteByte('{')
			out.WriteString(strconv.Itoa(node.minimum))
			out.WriteString(",}")
		case node.minimum == node.maximum:
			out.WriteByte('{')
			out.WriteString(strconv.Itoa(node.minimum))
			out.WriteByte('}')
		default:
			out.WriteByte('{')
			out.WriteString(strconv.Itoa(node.minimum))
			out.WriteByte(',')
			out.WriteString(strconv.Itoa(node.maximum))
			out.WriteByte('}')
		}
		return true
	case regexpCapture:
		out.WriteString("(?:")
		if !buildRE2Node(nodes, node.children[0], flags, out) {
			return false
		}
		out.WriteByte(')')
		return true
	case regexpBegin:
		out.WriteByte('^')
		return true
	case regexpEnd:
		out.WriteByte('$')
		return true
	case regexpStringBegin:
		out.WriteString(`\A`)
		return true
	case regexpStringEnd:
		out.WriteString(`\z`)
		return true
	case regexpWordBoundary:
		out.WriteString(`\b`)
		return true
	case regexpNotWordBoundary:
		out.WriteString(`\B`)
		return true
	default:
		return false
	}
}
func (parser *regexpParser) capturePreferences(index int, inherited regexpPreference, preferences []regexpPreference) {
	node := parser.nodes[index]
	effective := inherited
	if node.kind == regexpRepeat && effective == regexpNoPreference {
		effective = node.preference
	}
	if node.kind == regexpCapture {
		preference := effective
		if preference == regexpNoPreference {
			preference = parser.nodes[node.children[0]].preference
		}
		preferences[node.group] = preference
	}
	for _, child := range node.children {
		parser.capturePreferences(child, effective, preferences)
	}
}

func (parser *regexpParser) initialOptions() error {
	if strings.HasPrefix(string(parser.input), "***=") {
		parser.position = 4
		parser.flags.syntax = regexpQuote
		parser.flags.expanded = false
		return nil
	}
	if strings.HasPrefix(string(parser.input), "***:") {
		parser.position = 4
		parser.flags.syntax = regexpARE
	}
	if parser.flags.syntax != regexpARE || parser.position+2 >= len(parser.input) || parser.input[parser.position] != '(' || parser.input[parser.position+1] != '?' {
		return nil
	}
	switch parser.input[parser.position+2] {
	case ':', '=', '!', '<':
		return nil
	}
	end := parser.position + 2
	for end < len(parser.input) && parser.input[end] != ')' {
		end++
	}
	if end == len(parser.input) {
		return nil
	}
	for _, option := range parser.input[parser.position+2 : end] {
		switch option {
		case 'b':
			parser.flags.syntax = regexpBRE
		case 'c':
			parser.flags.ignoreCase = false
		case 'e':
			parser.flags.syntax = regexpERE
		case 'i':
			parser.flags.ignoreCase = true
		case 'm', 'n':
			parser.flags.newlineSensitive = true
			parser.flags.newlineAnchors = true
		case 'p':
			parser.flags.newlineSensitive = true
			parser.flags.newlineAnchors = false
		case 'q':
			parser.flags.syntax = regexpQuote
			parser.flags.expanded = false
		case 's':
			parser.flags.newlineSensitive = false
			parser.flags.newlineAnchors = false
		case 't':
			parser.flags.expanded = false
		case 'w':
			parser.flags.newlineSensitive = false
			parser.flags.newlineAnchors = true
		case 'x':
			parser.flags.expanded = true
		default:
			return regexpCompileError("invalid embedded option")
		}
	}
	parser.position = end + 1
	return nil
}

func (parser *regexpParser) addNode(node regexpNode) int {
	parser.nodes = append(parser.nodes, node)
	return len(parser.nodes) - 1
}

func (parser *regexpParser) combine(kind regexpNodeKind, children []int) int {
	if len(children) == 0 {
		return parser.addNode(regexpNode{kind: regexpEmpty})
	}
	if len(children) == 1 {
		return children[0]
	}
	preference := regexpNoPreference
	if kind == regexpAlternate {
		preference = regexpLongest
	} else {
		for _, child := range children {
			if parser.nodes[child].preference != regexpNoPreference {
				preference = parser.nodes[child].preference
				break
			}
		}
	}
	return parser.addNode(regexpNode{kind: kind, children: children, preference: preference})
}

func (parser *regexpParser) skipExpanded() {
	if !parser.flags.expanded {
		return
	}
	for parser.position < len(parser.input) {
		switch parser.input[parser.position] {
		case ' ', '\t', '\n', '\r', '\f':
			parser.position++
		case '#':
			for parser.position < len(parser.input) && parser.input[parser.position] != '\n' {
				parser.position++
			}
		default:
			return
		}
	}
}

func (parser *regexpParser) parseAlternation(group bool) (int, error) {
	parser.depth++
	defer func() { parser.depth-- }()
	if parser.depth > 256 {
		return 0, regexpCompileError("regular expression is too complex")
	}
	branches := make([]int, 0, 2)
	for {
		branch, err := parser.parseConcatenation(group)
		if err != nil {
			return 0, err
		}
		branches = append(branches, branch)
		parser.skipExpanded()
		if parser.flags.syntax == regexpBRE || parser.position >= len(parser.input) || parser.input[parser.position] != '|' {
			break
		}
		parser.position++
	}
	return parser.combine(regexpAlternate, branches), nil
}

func (parser *regexpParser) parseConcatenation(group bool) (int, error) {
	children := make([]int, 0, 4)
	branchStart := true
	for {
		parser.skipExpanded()
		if parser.position >= len(parser.input) {
			break
		}
		if parser.flags.syntax != regexpBRE && (parser.input[parser.position] == ')' || parser.input[parser.position] == '|') {
			break
		}
		if parser.flags.syntax == regexpBRE && group && parser.position+1 < len(parser.input) && parser.input[parser.position] == '\\' && parser.input[parser.position+1] == ')' {
			break
		}
		atom, err := parser.parseAtom(branchStart, group)
		if err != nil {
			return 0, err
		}
		atom, err = parser.parseQuantifier(atom)
		if err != nil {
			return 0, err
		}
		children = append(children, atom)
		branchStart = false
		if len(parser.nodes)*80 > int(parser.limit) {
			return 0, sqlError("54000", "regular expression exceeded memory budget")
		}
	}
	return parser.combine(regexpConcat, children), nil
}

func (parser *regexpParser) parseAtom(branchStart, group bool) (int, error) {
	if err := parser.ctx.Err(); err != nil {
		return 0, err
	}
	character := parser.input[parser.position]
	parser.position++
	if parser.flags.syntax == regexpBRE {
		switch character {
		case '^':
			if branchStart {
				return parser.addNode(regexpNode{kind: regexpBegin}), nil
			}
		case '$':
			if parser.position == len(parser.input) || (group && parser.position+1 < len(parser.input) && parser.input[parser.position] == '\\' && parser.input[parser.position+1] == ')') {
				return parser.addNode(regexpNode{kind: regexpEnd}), nil
			}
		case '.':
			return parser.addNode(regexpNode{kind: regexpDot}), nil
		case '[':
			return parser.parseClass()
		case '\\':
			return parser.parseBREBackslash()
		case '*':
			if !branchStart {
				return 0, regexpCompileError("quantifier operand invalid")
			}
		}
		return parser.addNode(regexpNode{kind: regexpLiteral, character: character}), nil
	}
	switch character {
	case '^':
		return parser.addNode(regexpNode{kind: regexpBegin}), nil
	case '$':
		return parser.addNode(regexpNode{kind: regexpEnd}), nil
	case '.':
		return parser.addNode(regexpNode{kind: regexpDot}), nil
	case '[':
		if parser.flags.syntax == regexpARE && parser.position+5 <= len(parser.input) {
			rest := string(parser.input[parser.position-1:])
			if strings.HasPrefix(rest, "[[:<:]]") {
				parser.position += 6
				return parser.addNode(regexpNode{kind: regexpWordBegin}), nil
			}
			if strings.HasPrefix(rest, "[[:>:]]") {
				parser.position += 6
				return parser.addNode(regexpNode{kind: regexpWordEnd}), nil
			}
		}
		return parser.parseClass()
	case '(':
		return parser.parseGroup()
	case '\\':
		return parser.parseAREEscape()
	case '*', '+', '?', '{':
		return 0, regexpCompileError("quantifier operand invalid")
	case ')':
		return 0, regexpCompileError("parentheses () not balanced")
	}
	return parser.addNode(regexpNode{kind: regexpLiteral, character: character}), nil
}

func (parser *regexpParser) parseGroup() (int, error) {
	kind := regexpCapture
	capturing := parser.inLookaround == 0
	if parser.flags.syntax == regexpARE && parser.position < len(parser.input) && parser.input[parser.position] == '?' {
		parser.position++
		capturing = false
		switch {
		case parser.take(':'):
			kind = regexpConcat
		case parser.take('='):
			kind = regexpLookAhead
			parser.inLookaround++
		case parser.take('!'):
			kind = regexpNegativeLookAhead
			parser.inLookaround++
		case parser.take('<') && parser.take('='):
			kind = regexpLookBehind
			parser.inLookaround++
		case parser.position > 0 && parser.input[parser.position-1] == '<' && parser.take('!'):
			kind = regexpNegativeLookBehind
			parser.inLookaround++
		default:
			return 0, regexpCompileError("invalid embedded option")
		}
	}
	group := 0
	if capturing {
		parser.groups++
		group = parser.groups
		parser.closedGroups = append(parser.closedGroups, false)
	}
	child, err := parser.parseAlternation(true)
	if kind == regexpLookAhead || kind == regexpNegativeLookAhead || kind == regexpLookBehind || kind == regexpNegativeLookBehind {
		parser.inLookaround--
	}
	if err != nil {
		return 0, err
	}
	parser.skipExpanded()
	if parser.position >= len(parser.input) || parser.input[parser.position] != ')' {
		return 0, regexpCompileError("parentheses () not balanced")
	}
	parser.position++
	if capturing {
		parser.closedGroups[group] = true
		return parser.addNode(regexpNode{kind: regexpCapture, children: []int{child}, group: group, preference: parser.nodes[child].preference}), nil
	}
	if kind == regexpConcat {
		return child, nil
	}
	return parser.addNode(regexpNode{kind: kind, children: []int{child}, preference: parser.nodes[child].preference}), nil
}

func (parser *regexpParser) take(character rune) bool {
	if parser.position < len(parser.input) && parser.input[parser.position] == character {
		parser.position++
		return true
	}
	return false
}

func (parser *regexpParser) parseBREBackslash() (int, error) {
	if parser.position >= len(parser.input) {
		return 0, regexpCompileError("invalid escape \\ sequence")
	}
	character := parser.input[parser.position]
	parser.position++
	switch character {
	case '(':
		parser.groups++
		group := parser.groups
		parser.closedGroups = append(parser.closedGroups, false)
		child, err := parser.parseAlternation(true)
		if err != nil {
			return 0, err
		}
		if parser.position+1 >= len(parser.input) || parser.input[parser.position] != '\\' || parser.input[parser.position+1] != ')' {
			return 0, regexpCompileError("parentheses () not balanced")
		}
		parser.position += 2
		parser.closedGroups[group] = true
		return parser.addNode(regexpNode{kind: regexpCapture, children: []int{child}, group: group, preference: parser.nodes[child].preference}), nil
	case '<':
		return parser.addNode(regexpNode{kind: regexpWordBegin}), nil
	case '>':
		return parser.addNode(regexpNode{kind: regexpWordEnd}), nil
	}
	if character >= '1' && character <= '9' {
		group := int(character - '0')
		if group >= len(parser.closedGroups) || !parser.closedGroups[group] {
			return 0, regexpCompileError("invalid backreference number")
		}
		return parser.addNode(regexpNode{kind: regexpBackref, group: group}), nil
	}
	return parser.addNode(regexpNode{kind: regexpLiteral, character: character}), nil
}

func (parser *regexpParser) parseAREEscape() (int, error) {
	if parser.position >= len(parser.input) {
		return 0, regexpCompileError("invalid escape \\ sequence")
	}
	character := parser.input[parser.position]
	parser.position++
	if parser.flags.syntax == regexpERE {
		return parser.addNode(regexpNode{kind: regexpLiteral, character: character}), nil
	}
	switch character {
	case 'A':
		return parser.addNode(regexpNode{kind: regexpStringBegin}), nil
	case 'm':
		return parser.addNode(regexpNode{kind: regexpWordBegin}), nil
	case 'M':
		return parser.addNode(regexpNode{kind: regexpWordEnd}), nil
	case 'y':
		return parser.addNode(regexpNode{kind: regexpWordBoundary}), nil
	case 'Y':
		return parser.addNode(regexpNode{kind: regexpNotWordBoundary}), nil
	case 'Z':
		return parser.addNode(regexpNode{kind: regexpStringEnd}), nil
	case 'd', 'D', 's', 'S', 'w', 'W':
		term, _ := regexpClassEscape(character)
		return parser.addNode(regexpNode{kind: regexpClassNode, class: regexpClass{terms: []regexpClassTerm{term}}}), nil
	case 'a':
		character = '\a'
	case 'b':
		character = '\b'
	case 'B':
		character = '\\'
	case 'e':
		character = 0x1b
	case 'f':
		character = '\f'
	case 'n':
		character = '\n'
	case 'r':
		character = '\r'
	case 't':
		character = '\t'
	case 'v':
		character = '\v'
	case 'c':
		if parser.position >= len(parser.input) || parser.input[parser.position] > 0x7f {
			return 0, regexpCompileError("invalid escape \\ sequence")
		}
		character = parser.input[parser.position] & 0x1f
		parser.position++
	case 'u':
		value, err := parser.parseHex(4, 4)
		if err != nil {
			return 0, err
		}
		character = value
	case 'U':
		value, err := parser.parseHex(8, 8)
		if err != nil {
			return 0, err
		}
		character = value
	case 'x':
		value, err := parser.parseHex(1, -1)
		if err != nil {
			return 0, err
		}
		character = value
	case '0':
		character = parser.parseOctal(0, 2)
	default:
		if character >= '1' && character <= '9' {
			start := parser.position - 1
			for parser.position < len(parser.input) && parser.input[parser.position] >= '0' && parser.input[parser.position] <= '9' {
				parser.position++
			}
			digits := parser.input[start:parser.position]
			group64, _ := strconv.ParseInt(string(digits), 10, 32)
			group := int(group64)
			if group < len(parser.closedGroups) && parser.closedGroups[group] {
				if parser.inLookaround != 0 {
					return 0, regexpCompileError("invalid backreference in look-around constraint")
				}
				return parser.addNode(regexpNode{kind: regexpBackref, group: group}), nil
			}
			if len(digits) == 1 {
				return 0, regexpCompileError("invalid backreference number")
			}
			parser.position = start
			character = parser.parseOctal(0, 3)
		} else if (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z') {
			return 0, regexpCompileError("invalid escape \\ sequence")
		}
	}
	if character == 0 || !utf8.ValidRune(character) {
		return 0, regexpCompileError("invalid escape \\ sequence")
	}
	return parser.addNode(regexpNode{kind: regexpLiteral, character: character}), nil
}

func (parser *regexpParser) parseHex(minimum, maximum int) (rune, error) {
	start := parser.position
	value := uint64(0)
	overflow := false
	for parser.position < len(parser.input) && (maximum < 0 || parser.position-start < maximum) {
		digit, ok := hexadecimalDigit(parser.input[parser.position])
		if !ok {
			break
		}
		if value > utf8.MaxRune/16 {
			overflow = true
		} else {
			value = value*16 + uint64(digit)
			if value > utf8.MaxRune {
				overflow = true
			}
		}
		parser.position++
	}
	if parser.position-start < minimum || overflow || value == 0 || value >= 0xd800 && value <= 0xdfff {
		return 0, regexpCompileError("invalid escape \\\\ sequence")
	}
	return rune(value), nil
}

func hexadecimalDigit(character rune) (int, bool) {
	switch {
	case character >= '0' && character <= '9':
		return int(character - '0'), true
	case character >= 'a' && character <= 'f':
		return int(character-'a') + 10, true
	case character >= 'A' && character <= 'F':
		return int(character-'A') + 10, true
	default:
		return 0, false
	}
}

func (parser *regexpParser) parseOctal(initial, maximum int) rune {
	value := initial
	count := 0
	for parser.position < len(parser.input) && count < maximum && parser.input[parser.position] >= '0' && parser.input[parser.position] <= '7' {
		value = value*8 + int(parser.input[parser.position]-'0')
		parser.position++
		count++
	}
	return rune(value)
}

func (parser *regexpParser) parseQuantifier(atom int) (int, error) {
	parser.skipExpanded()
	if parser.position >= len(parser.input) {
		return atom, nil
	}
	minimum, maximum := -1, -1
	if parser.flags.syntax == regexpBRE {
		if parser.input[parser.position] == '*' {
			minimum, maximum = 0, -1
			parser.position++
		} else if parser.position+1 < len(parser.input) && parser.input[parser.position] == '\\' && parser.input[parser.position+1] == '{' {
			parser.position += 2
			var err error
			minimum, maximum, err = parser.parseBounds('}', true)
			if err != nil {
				return 0, err
			}
		} else {
			return atom, nil
		}
	} else {
		switch parser.input[parser.position] {
		case '*':
			minimum, maximum = 0, -1
			parser.position++
		case '+':
			minimum, maximum = 1, -1
			parser.position++
		case '?':
			minimum, maximum = 0, 1
			parser.position++
		case '{':
			parser.position++
			var err error
			minimum, maximum, err = parser.parseBounds('}', false)
			if err != nil {
				return 0, err
			}
		default:
			return atom, nil
		}
	}
	switch parser.nodes[atom].kind {
	case regexpBegin, regexpEnd, regexpStringBegin, regexpStringEnd, regexpWordBegin, regexpWordEnd, regexpWordBoundary, regexpNotWordBoundary, regexpLookAhead, regexpNegativeLookAhead, regexpLookBehind, regexpNegativeLookBehind:
		return 0, regexpCompileError("quantifier operand invalid")
	}
	preference := regexpLongest
	if parser.flags.syntax == regexpARE && parser.position < len(parser.input) && parser.input[parser.position] == '?' {
		preference = regexpShortest
		parser.position++
	}
	parser.skipExpanded()
	if parser.position < len(parser.input) {
		next := parser.input[parser.position]
		if next == '*' || parser.flags.syntax != regexpBRE && (next == '+' || next == '?' || next == '{') {
			return 0, regexpCompileError("quantifier operand invalid")
		}
	}
	return parser.addNode(regexpNode{kind: regexpRepeat, children: []int{atom}, minimum: minimum, maximum: maximum, preference: preference}), nil
}

func (parser *regexpParser) parseBounds(close rune, escapedClose bool) (int, int, error) {
	start := parser.position
	for parser.position < len(parser.input) && parser.input[parser.position] >= '0' && parser.input[parser.position] <= '9' {
		parser.position++
	}
	if parser.position == start {
		return 0, 0, regexpCompileError("invalid repetition count(s)")
	}
	minimum64, _ := strconv.ParseInt(string(parser.input[start:parser.position]), 10, 32)
	minimum := int(minimum64)
	maximum := minimum
	if parser.position < len(parser.input) && parser.input[parser.position] == ',' {
		parser.position++
		start = parser.position
		for parser.position < len(parser.input) && parser.input[parser.position] >= '0' && parser.input[parser.position] <= '9' {
			parser.position++
		}
		if parser.position == start {
			maximum = -1
		} else {
			maximum64, _ := strconv.ParseInt(string(parser.input[start:parser.position]), 10, 32)
			maximum = int(maximum64)
		}
	}
	closed := false
	if escapedClose {
		closed = parser.position+1 < len(parser.input) && parser.input[parser.position] == '\\' && parser.input[parser.position+1] == close
		if closed {
			parser.position += 2
		}
	} else if parser.position < len(parser.input) && parser.input[parser.position] == close {
		closed = true
		parser.position++
	}
	if !closed {
		return 0, 0, regexpCompileError("braces {} not balanced")
	}
	if minimum > 255 || maximum > 255 || maximum >= 0 && maximum < minimum {
		return 0, 0, regexpCompileError("invalid repetition count(s)")
	}
	return minimum, maximum, nil
}

func (parser *regexpParser) parseClass() (int, error) {
	class := regexpClass{}
	if parser.position < len(parser.input) && parser.input[parser.position] == '^' {
		class.negated = true
		parser.position++
	}
	first := true
	for parser.position < len(parser.input) {
		if parser.input[parser.position] == ']' && !first {
			parser.position++
			return parser.addNode(regexpNode{kind: regexpClassNode, class: class}), nil
		}
		left, literal, err := parser.parseClassTerm(first)
		if err != nil {
			return 0, err
		}
		first = false
		if literal && parser.position < len(parser.input) && parser.input[parser.position] == '-' && parser.position+1 < len(parser.input) && parser.input[parser.position+1] != ']' {
			parser.position++
			right, rightLiteral, err := parser.parseClassTerm(false)
			if err != nil {
				return 0, err
			}
			if !rightLiteral || left.value > right.value {
				return 0, regexpCompileError("invalid character range")
			}
			left = regexpClassTerm{kind: regexpClassRange, rangeVal: regexpRuneRange{first: left.value, last: right.value}}
		}
		class.terms = append(class.terms, left)
	}
	return 0, regexpCompileError("brackets [] not balanced")
}

func (parser *regexpParser) parseClassTerm(first bool) (regexpClassTerm, bool, error) {
	if parser.position >= len(parser.input) {
		return regexpClassTerm{}, false, regexpCompileError("brackets [] not balanced")
	}
	character := parser.input[parser.position]
	parser.position++
	if character == ']' && first {
		return regexpClassTerm{kind: regexpClassLiteral, value: character}, true, nil
	}
	if character == '[' && parser.position < len(parser.input) {
		marker := parser.input[parser.position]
		if marker == ':' || marker == '.' || marker == '=' {
			parser.position++
			start := parser.position
			for parser.position+1 < len(parser.input) && !(parser.input[parser.position] == marker && parser.input[parser.position+1] == ']') {
				parser.position++
			}
			if parser.position+1 >= len(parser.input) {
				return regexpClassTerm{}, false, regexpCompileError("brackets [] not balanced")
			}
			value := parser.input[start:parser.position]
			parser.position += 2
			if marker == ':' {
				term, ok := regexpNamedClass(string(value))
				if !ok {
					return regexpClassTerm{}, false, regexpCompileError("invalid character class")
				}
				return term, false, nil
			}
			if len(value) != 1 {
				return regexpClassTerm{}, false, regexpCompileError("invalid collating element")
			}
			return regexpClassTerm{kind: regexpClassLiteral, value: value[0]}, true, nil
		}
	}
	if character == '\\' && parser.flags.syntax == regexpARE {
		if parser.position >= len(parser.input) {
			return regexpClassTerm{}, false, regexpCompileError("invalid escape \\ sequence")
		}
		escape := parser.input[parser.position]
		parser.position++
		if term, ok := regexpClassEscape(escape); ok {
			return term, false, nil
		}
		parser.position--
		node, err := parser.parseAREEscape()
		if err != nil {
			return regexpClassTerm{}, false, err
		}
		parsed := parser.nodes[node]
		if parsed.kind != regexpLiteral {
			return regexpClassTerm{}, false, regexpCompileError("invalid escape \\ sequence")
		}
		return regexpClassTerm{kind: regexpClassLiteral, value: parsed.character}, true, nil
	}
	return regexpClassTerm{kind: regexpClassLiteral, value: character}, true, nil
}

func regexpClassEscape(character rune) (regexpClassTerm, bool) {
	term := regexpClassTerm{}
	switch character {
	case 'd', 'D':
		term.kind = regexpClassDigit
	case 's', 'S':
		term.kind = regexpClassSpace
	case 'w', 'W':
		term.kind = regexpClassWord
	default:
		return regexpClassTerm{}, false
	}
	term.negated = character == 'D' || character == 'S' || character == 'W'
	return term, true
}

func regexpNamedClass(name string) (regexpClassTerm, bool) {
	kind := regexpClassLiteral
	switch name {
	case "alnum":
		kind = regexpClassAlnum
	case "alpha":
		kind = regexpClassAlpha
	case "ascii":
		kind = regexpClassASCII
	case "blank":
		kind = regexpClassBlank
	case "cntrl":
		kind = regexpClassControl
	case "digit":
		kind = regexpClassDigit
	case "graph":
		kind = regexpClassGraph
	case "lower":
		kind = regexpClassLower
	case "print":
		kind = regexpClassPrint
	case "punct":
		kind = regexpClassPunct
	case "space":
		kind = regexpClassSpace
	case "upper":
		kind = regexpClassUpper
	case "word":
		kind = regexpClassWord
	case "xdigit":
		kind = regexpClassXDigit
	default:
		return regexpClassTerm{}, false
	}
	return regexpClassTerm{kind: kind}, true
}

func regexpCompileError(message string) error {
	return sqlError("2201B", "invalid regular expression: "+message)
}

func (program regexpProgram) find(runtime *regexpRuntime, text []rune, start int) (regexpMatch, bool, error) {
	return program.findWithMode(runtime, text, start, true)
}

func (program regexpProgram) findWithMode(runtime *regexpRuntime, text []rune, start int, needCaptures bool) (regexpMatch, bool, error) {
	if start < 0 {
		start = 0
	}
	trackSpans := needCaptures || program.hasBackref
	for position := start; position <= len(text); position++ {
		if err := runtime.tick(); err != nil {
			return regexpMatch{}, false, err
		}
		runtime.liveBytes = 0
		var spans []regexpSpan
		if trackSpans {
			spans = make([]regexpSpan, program.groups+1)
		}
		states, err := program.matchNode(runtime, program.root, text, regexpState{position: position, spans: spans}, trackSpans)
		if err != nil {
			runtime.liveBytes = 0
			return regexpMatch{}, false, err
		}
		if len(states) == 0 {
			continue
		}
		best := states[0]
		for _, candidate := range states[1:] {
			if program.better(candidate, best, position, trackSpans) {
				best = candidate
			}
		}
		runtime.releaseStates(len(states))
		if best.spans == nil {
			best.spans = make([]regexpSpan, program.groups+1)
		}
		best.spans[0] = regexpSpan{start: position, end: best.position, valid: true}
		return regexpMatch{spans: best.spans}, true, nil
	}
	return regexpMatch{}, false, nil
}

func (program regexpProgram) betterSpans(candidate, current regexpState) bool {
	for group := 1; group <= program.groups; group++ {
		a, b := candidate.spans[group], current.spans[group]
		if a.valid != b.valid {
			return a.valid
		}
		if !a.valid || a.start == b.start && a.end == b.end {
			continue
		}
		if a.start != b.start {
			return a.start < b.start
		}
		if program.preferences[group] == regexpShortest {
			return a.end < b.end
		}
		return a.end > b.end
	}
	return false
}

func (program regexpProgram) better(candidate, current regexpState, start int, trackSpans bool) bool {
	preference := program.nodes[program.root].preference
	candidateLength, currentLength := candidate.position-start, current.position-start
	if candidateLength != currentLength {
		if preference == regexpShortest {
			return candidateLength < currentLength
		}
		return candidateLength > currentLength
	}
	if !trackSpans {
		return false
	}
	return program.betterSpans(candidate, current)
}

func regexpStatesEqual(a, b regexpState) bool {
	if a.position != b.position || len(a.spans) != len(b.spans) {
		return false
	}
	for i := range a.spans {
		if a.spans[i] != b.spans[i] {
			return false
		}
	}
	return true
}

func (program regexpProgram) findStateByPos(states []regexpState, byPos map[int]int, pos int) (int, bool) {
	if byPos != nil {
		idx, ok := byPos[pos]
		return idx, ok
	}
	for i := range states {
		if states[i].position == pos {
			return i, true
		}
	}
	return -1, false
}

func (program regexpProgram) addStateDedup(
	runtime *regexpRuntime,
	states []regexpState,
	byPos *map[int]int,
	buckets *map[int][]int,
	candidate regexpState,
	dedupByPos bool,
	trackSpans bool,
) ([]regexpState, error) {
	if dedupByPos {
		if idx, exists := program.findStateByPos(states, *byPos, candidate.position); exists {
			if trackSpans && program.betterSpans(candidate, states[idx]) {
				states[idx] = candidate
			}
			return states, nil
		}
		var err error
		states, err = runtime.appendState(states, candidate)
		if err != nil {
			return nil, err
		}
		newIdx := len(states) - 1
		if *byPos != nil {
			(*byPos)[candidate.position] = newIdx
		} else if len(states) > 8 {
			m := make(map[int]int, len(states)*2)
			for i := range states {
				m[states[i].position] = i
			}
			*byPos = m
		}
		return states, nil
	}
	if *buckets != nil {
		for _, idx := range (*buckets)[candidate.position] {
			if regexpStatesEqual(states[idx], candidate) {
				return states, nil
			}
		}
	} else {
		for i := range states {
			if regexpStatesEqual(states[i], candidate) {
				return states, nil
			}
		}
	}
	var err error
	states, err = runtime.appendState(states, candidate)
	if err != nil {
		return nil, err
	}
	newIdx := len(states) - 1
	if *buckets != nil {
		(*buckets)[candidate.position] = append((*buckets)[candidate.position], newIdx)
	} else if len(states) > 16 {
		b := make(map[int][]int, len(states))
		for i := range states {
			pos := states[i].position
			b[pos] = append(b[pos], i)
		}
		*buckets = b
	}
	return states, nil
}

func (program regexpProgram) matchNode(runtime *regexpRuntime, index int, text []rune, state regexpState, trackSpans bool) ([]regexpState, error) {
	if err := runtime.tick(); err != nil {
		return nil, err
	}
	runtime.evalDepth++
	if runtime.evalDepth > regexpMaxEvalDepth {
		runtime.evalDepth--
		return nil, sqlError("54001", "regular expression nesting depth exceeded")
	}
	defer func() { runtime.evalDepth-- }()
	node := program.nodes[index]
	switch node.kind {
	case regexpEmpty:
		if err := runtime.acquireStates(1); err != nil {
			return nil, err
		}
		return []regexpState{state}, nil
	case regexpLiteral:
		if state.position < len(text) && regexpRuneEqual(text[state.position], node.character, program.flags.ignoreCase) {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			state.position++
			return []regexpState{state}, nil
		}
	case regexpDot:
		if state.position < len(text) && (!program.flags.newlineSensitive || text[state.position] != '\n') {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			state.position++
			return []regexpState{state}, nil
		}
	case regexpClassNode:
		if state.position < len(text) && node.class.matches(text[state.position], program.flags) {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			state.position++
			return []regexpState{state}, nil
		}
	case regexpConcat:
		if err := runtime.acquireStates(1); err != nil {
			return nil, err
		}
		states := []regexpState{state}
		dedupByPos := !program.hasBackref && (!trackSpans || !program.inMultiGroupRepeat[index])
		for _, child := range node.children {
			next := make([]regexpState, 0, len(states))
			var nextByPos map[int]int
			var nextBuckets map[int][]int
			for _, current := range states {
				matched, err := program.matchNode(runtime, child, text, current, trackSpans)
				if err != nil {
					runtime.releaseStates(len(states) + len(next))
					return nil, err
				}
				for _, result := range matched {
					added, err := program.addStateDedup(runtime, next, &nextByPos, &nextBuckets, result, dedupByPos, trackSpans)
					if err != nil {
						runtime.releaseStates(len(matched) + len(states) + len(next))
						return nil, err
					}
					next = added
				}
				runtime.releaseStates(len(matched))
			}
			runtime.releaseStates(len(states))
			states = next
			if len(states) == 0 {
				break
			}
		}
		return states, nil
	case regexpAlternate:
		var states []regexpState
		var statesByPos map[int]int
		var statesBuckets map[int][]int
		dedupByPos := !program.hasBackref && (!trackSpans || !program.inMultiGroupRepeat[index])
		for _, child := range node.children {
			matched, err := program.matchNode(runtime, child, text, state, trackSpans)
			if err != nil {
				runtime.releaseStates(len(states))
				return nil, err
			}
			for _, result := range matched {
				added, err := program.addStateDedup(runtime, states, &statesByPos, &statesBuckets, result, dedupByPos, trackSpans)
				if err != nil {
					runtime.releaseStates(len(matched) + len(states))
					return nil, err
				}
				states = added
			}
			runtime.releaseStates(len(matched))
		}
		return states, nil
	case regexpRepeat:
		return program.matchRepeat(runtime, index, text, state, trackSpans)
	case regexpCapture:
		matched, err := program.matchNode(runtime, node.children[0], text, state, trackSpans)
		if err != nil {
			return nil, err
		}
		if !trackSpans {
			return matched, nil
		}
		for at := range matched {
			spans := append([]regexpSpan(nil), matched[at].spans...)
			spans[node.group] = regexpSpan{start: state.position, end: matched[at].position, valid: true}
			matched[at].spans = spans
		}
		return matched, nil
	case regexpBackref:
		span := state.spans[node.group]
		if !span.valid || span.end-span.start > len(text)-state.position {
			return nil, nil
		}
		for offset := 0; offset < span.end-span.start; offset++ {
			if !regexpRuneEqual(text[span.start+offset], text[state.position+offset], program.flags.ignoreCase) {
				return nil, nil
			}
		}
		if err := runtime.acquireStates(1); err != nil {
			return nil, err
		}
		state.position += span.end - span.start
		return []regexpState{state}, nil
	case regexpBegin:
		if state.position == 0 || program.flags.newlineAnchors && state.position > 0 && text[state.position-1] == '\n' {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			return []regexpState{state}, nil
		}
	case regexpEnd:
		if state.position == len(text) || program.flags.newlineAnchors && state.position < len(text) && text[state.position] == '\n' {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			return []regexpState{state}, nil
		}
	case regexpStringBegin:
		if state.position == 0 {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			return []regexpState{state}, nil
		}
	case regexpStringEnd:
		if state.position == len(text) {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			return []regexpState{state}, nil
		}
	case regexpWordBegin:
		if (state.position == 0 || !regexpWord(text[state.position-1])) && state.position < len(text) && regexpWord(text[state.position]) {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			return []regexpState{state}, nil
		}
	case regexpWordEnd:
		if state.position > 0 && regexpWord(text[state.position-1]) && (state.position == len(text) || !regexpWord(text[state.position])) {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			return []regexpState{state}, nil
		}
	case regexpWordBoundary, regexpNotWordBoundary:
		left := state.position > 0 && regexpWord(text[state.position-1])
		right := state.position < len(text) && regexpWord(text[state.position])
		boundary := left != right
		if boundary == (node.kind == regexpWordBoundary) {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			return []regexpState{state}, nil
		}
	case regexpLookAhead, regexpNegativeLookAhead:
		matched, err := program.matchNode(runtime, node.children[0], text, state, program.hasBackref)
		if err != nil {
			return nil, err
		}
		success := len(matched) != 0
		runtime.releaseStates(len(matched))
		if success == (node.kind == regexpLookAhead) {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			return []regexpState{state}, nil
		}
	case regexpLookBehind, regexpNegativeLookBehind:
		success := false
		for begin := 0; begin <= state.position && !success; begin++ {
			if err := runtime.tick(); err != nil {
				return nil, err
			}
			candidate := regexpState{position: begin, spans: state.spans}
			matched, err := program.matchNode(runtime, node.children[0], text, candidate, program.hasBackref)
			if err != nil {
				return nil, err
			}
			for _, result := range matched {
				if result.position == state.position {
					success = true
					break
				}
			}
			runtime.releaseStates(len(matched))
		}
		if success == (node.kind == regexpLookBehind) {
			if err := runtime.acquireStates(1); err != nil {
				return nil, err
			}
			return []regexpState{state}, nil
		}
	}
	return nil, nil
}

func (program regexpProgram) matchRepeat(runtime *regexpRuntime, index int, text []rune, state regexpState, trackSpans bool) ([]regexpState, error) {
	node := program.nodes[index]
	if err := runtime.acquireStates(1); err != nil {
		return nil, err
	}
	frontier := []regexpState{state}
	var results []regexpState
	var resultsByPos map[int]int
	var resultsBuckets map[int][]int
	dedupByPos := !program.hasBackref && (!trackSpans || !program.inMultiGroupRepeat[index])
	maximum := node.maximum
	if maximum < 0 {
		maximum = len(text) - state.position + 1
	}
	for count := 0; count <= maximum && len(frontier) != 0; count++ {
		if err := runtime.tick(); err != nil {
			runtime.releaseStates(len(frontier) + len(results))
			return nil, err
		}
		if count >= node.minimum {
			for _, candidate := range frontier {
				added, err := program.addStateDedup(runtime, results, &resultsByPos, &resultsBuckets, candidate, dedupByPos, trackSpans)
				if err != nil {
					runtime.releaseStates(len(frontier) + len(results))
					return nil, err
				}
				results = added
			}
		}
		if count == maximum {
			break
		}
		next := make([]regexpState, 0, len(frontier))
		var nextByPos map[int]int
		var nextBuckets map[int][]int
		for _, candidate := range frontier {
			matched, err := program.matchNode(runtime, node.children[0], text, candidate, trackSpans)
			if err != nil {
				runtime.releaseStates(len(frontier) + len(next) + len(results))
				return nil, err
			}
			for _, result := range matched {
				if result.position == candidate.position {
					if count+1 >= node.minimum {
						added, err := program.addStateDedup(runtime, results, &resultsByPos, &resultsBuckets, result, dedupByPos, trackSpans)
						if err != nil {
							runtime.releaseStates(len(matched) + len(frontier) + len(next) + len(results))
							return nil, err
						}
						results = added
					}
					continue
				}
				if dedupByPos && count+1 >= node.minimum {
					if rIdx, seen := program.findStateByPos(results, resultsByPos, result.position); seen {
						if !trackSpans || !program.betterSpans(result, results[rIdx]) {
							continue
						}
					}
				}
				added, err := program.addStateDedup(runtime, next, &nextByPos, &nextBuckets, result, dedupByPos, trackSpans)
				if err != nil {
					runtime.releaseStates(len(matched) + len(frontier) + len(next) + len(results))
					return nil, err
				}
				next = added
			}
			runtime.releaseStates(len(matched))
		}
		runtime.releaseStates(len(frontier))
		frontier = next
	}
	runtime.releaseStates(len(frontier))
	return results, nil
}

func (class regexpClass) matches(character rune, flags regexpFlags) bool {
	matched := false
	for _, term := range class.terms {
		termMatch := term.matches(character, flags.ignoreCase)
		if term.negated {
			termMatch = !termMatch
		}
		matched = matched || termMatch
	}
	if class.negated {
		matched = !matched
		if flags.newlineSensitive && character == '\n' {
			return false
		}
	}
	return matched
}

func (term regexpClassTerm) matches(character rune, ignoreCase bool) bool {
	test := character
	if ignoreCase {
		test = regexpFold(test)
	}
	switch term.kind {
	case regexpClassLiteral:
		return regexpRuneEqual(test, term.value, ignoreCase)
	case regexpClassRange:
		first, last := term.rangeVal.first, term.rangeVal.last
		if character >= first && character <= last {
			return true
		}
		if ignoreCase {
			if character >= 'a' && character <= 'z' {
				upper := character - ('a' - 'A')
				return upper >= first && upper <= last
			}
			if character >= 'A' && character <= 'Z' {
				lower := character + ('a' - 'A')
				return lower >= first && lower <= last
			}
		}
		return false
	case regexpClassAlnum:
		return regexpAlpha(character) || regexpDigit(character)
	case regexpClassAlpha:
		return regexpAlpha(character)
	case regexpClassASCII:
		return character >= 0 && character <= 0x7f
	case regexpClassBlank:
		return character == ' ' || character == '\t'
	case regexpClassControl:
		return character >= 0 && character < 0x20 || character == 0x7f
	case regexpClassDigit:
		return regexpDigit(character)
	case regexpClassGraph:
		return character >= 0x21 && character <= 0x7e
	case regexpClassLower:
		return character >= 'a' && character <= 'z' || ignoreCase && character >= 'A' && character <= 'Z'
	case regexpClassPrint:
		return character >= 0x20 && character <= 0x7e
	case regexpClassPunct:
		return character >= 0x21 && character <= 0x7e && !regexpAlpha(character) && !regexpDigit(character)
	case regexpClassSpace:
		return character == ' ' || character >= '\t' && character <= '\r'
	case regexpClassUpper:
		return character >= 'A' && character <= 'Z' || ignoreCase && character >= 'a' && character <= 'z'
	case regexpClassWord:
		return regexpWord(character)
	case regexpClassXDigit:
		_, ok := hexadecimalDigit(character)
		return ok
	default:
		return false
	}
}

func regexpRuneEqual(left, right rune, ignoreCase bool) bool {
	if ignoreCase {
		left, right = regexpFold(left), regexpFold(right)
	}
	return left == right
}

func regexpFold(character rune) rune {
	if character >= 'A' && character <= 'Z' {
		return character + ('a' - 'A')
	}
	return character
}

func regexpAlpha(character rune) bool {
	return character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z'
}

func regexpDigit(character rune) bool { return character >= '0' && character <= '9' }

func regexpWord(character rune) bool {
	return regexpAlpha(character) || regexpDigit(character) || character == '_'
}
