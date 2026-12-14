package builtin

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/gosuda/supersql-alpha/internal/model"
)

type ws8TestRandom struct {
	next uint64
}

func (r *ws8TestRandom) RandomUint64(context.Context) (uint64, error) {
	r.next += 0x9e3779b97f4a7c15
	return r.next, nil
}

func (r *ws8TestRandom) SeedRandom(context.Context, float64) error { return nil }

type ws8TestTemporal struct {
	ts model.SQLTimestamp
}

func (t ws8TestTemporal) TransactionTimestamp(context.Context) (model.SQLTimestamp, error) {
	return t.ts, nil
}

func (t ws8TestTemporal) StatementTimestamp(context.Context) (model.SQLTimestamp, error) {
	return t.ts, nil
}

func (t ws8TestTemporal) ClockTimestamp(context.Context) (model.SQLTimestamp, error) {
	return t.ts, nil
}

type ws8TestSettings struct {
	values map[string]string
}

func (s ws8TestSettings) CurrentSetting(_ context.Context, name string, missingOK bool) (model.Value, error) {
	if v, ok := s.values[name]; ok {
		return model.StringVal(v), nil
	}
	if missingOK {
		return model.NullVal(model.TypeString), nil
	}
	return model.Value{}, sqlError("42704", "unrecognized configuration parameter")
}

func (s ws8TestSettings) SetConfig(context.Context, string, *string, bool, uint64) (model.Value, error) {
	return model.Value{}, sqlError("0A000", "unsupported")
}

func (s ws8TestSettings) FormatLocale(context.Context) (model.FormatLocale, error) {
	return nativeTestFormatLocale, nil
}

type ws8TestCollationResolver struct {
	specs map[model.CollationID]ICUCollationSpec
}

func (r ws8TestCollationResolver) ResolveCollation(id model.CollationID) (ICUCollationSpec, bool) {
	spec, ok := r.specs[id]
	return spec, ok
}

func (r ws8TestCollationResolver) CollationFingerprint() [sha256.Size]byte {
	return sha256.Sum256([]byte("ws8-test-collations"))
}

func TestWS8BinaryMultirangeAndPrimitiveBounds(t *testing.T) {
	ctx := t.Context()
	// WS8-1: 4-byte binary multirange count = MaxInt32 must fail with 22P03 without OOM.
	multirangeLayout := model.TypeLayout{Type: model.Type{ID: 4451, Modifier: -1, Storage: model.TypeBytes}}
	mrCodec, err := ResolveTypeBinaryCodec(ctx, multirangeLayout, ResolveOptions{}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	badCount := []byte{0x7f, 0xff, 0xff, 0xff}
	_, err = mrCodec.Input(ctx, []model.Value{model.BytesVal(badCount)}, CallBudget{OutputBytes: 1 << 20, MemoryBytes: 1 << 20})
	requireReplacementSQLState(t, err, "22P03")

	// WS8-12: binary jsonpath round-trip succeeds instead of unconditionally hitting 54000.
	jpLayout := model.TypeLayout{Type: model.Type{ID: 4072, Modifier: -1, Storage: model.TypeBytes}}
	jpCodec, err := ResolveTypeBinaryCodec(ctx, jpLayout, ResolveOptions{}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := CompileJSONPath(ctx, "$.a", 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	wireJP, err := EncodeJSONPathBinary(ctx, plan, 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	decodedJP, err := jpCodec.Input(ctx, []model.Value{model.BytesVal(wireJP)}, CallBudget{OutputBytes: 1 << 20, MemoryBytes: 1 << 20})
	if err != nil || decodedJP.Type != model.TypeBytes {
		t.Fatalf("binary jsonpath decode = %v, %v", decodedJP, err)
	}

	// WS8-12: binary date and timestamp enforce finite bounds while allowing ±infinity.
	dateCodec, err := ResolveTypeBinaryCodec(ctx, model.TypeLayout{Type: model.Type{ID: 1082, Modifier: -1, Storage: model.TypeTimestamp}}, ResolveOptions{}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var badDate [4]byte
	badDateVal := int32(-dateEpochJulian - 1)
	binary.BigEndian.PutUint32(badDate[:], uint32(badDateVal))
	_, err = dateCodec.Input(ctx, []model.Value{model.BytesVal(badDate[:])}, CallBudget{OutputBytes: 1 << 20, MemoryBytes: 1 << 20})
	requireReplacementSQLState(t, err, "22008")
	var infDate [4]byte
	binary.BigEndian.PutUint32(infDate[:], uint32(math.MaxInt32))
	gotDate, err := dateCodec.Input(ctx, []model.Value{model.BytesVal(infDate[:])}, CallBudget{OutputBytes: 1 << 20, MemoryBytes: 1 << 20})
	if err != nil || gotDate.IntVal != math.MaxInt32 {
		t.Fatalf("binary +inf date = %v, %v", gotDate, err)
	}

	tsCodec, err := ResolveTypeBinaryCodec(ctx, model.TypeLayout{Type: model.Type{ID: 1114, Modifier: -1, Storage: model.TypeTimestamp}}, ResolveOptions{}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var badTS [8]byte
	badTSVal := int64(timestampMinimum - 1)
	binary.BigEndian.PutUint64(badTS[:], uint64(badTSVal))
	_, err = tsCodec.Input(ctx, []model.Value{model.BytesVal(badTS[:])}, CallBudget{OutputBytes: 1 << 20, MemoryBytes: 1 << 20})
	requireReplacementSQLState(t, err, "22008")

	// WS8-23: decodeNumericWire preserves negative-weight digits and respects budget.
	numCodec, err := ResolveTypeBinaryCodec(ctx, model.TypeLayout{Type: model.Type{ID: 1700, Modifier: -1, Storage: model.TypeNumeric}}, ResolveOptions{}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	// ndigits=0, weight=32767, sign=0, scale=16383 with tiny MemoryBytes must fail with 54000.
	var hugeZero [8]byte
	binary.BigEndian.PutUint16(hugeZero[0:2], 0)
	binary.BigEndian.PutUint16(hugeZero[2:4], 32767)
	binary.BigEndian.PutUint16(hugeZero[4:6], 0)
	binary.BigEndian.PutUint16(hugeZero[6:8], 16383)
	_, err = numCodec.Input(ctx, []model.Value{model.BytesVal(hugeZero[:])}, CallBudget{OutputBytes: 1 << 20, MemoryBytes: 1024})
	requireReplacementSQLState(t, err, "54000")

	// ndigits=1, weight=-2, sign=0, scale=4, digit=[5] => 0.00000005 (not 0.0000).
	var negWeight [10]byte
	binary.BigEndian.PutUint16(negWeight[0:2], 1)
	negWeightVal := int16(-2)
	binary.BigEndian.PutUint16(negWeight[2:4], uint16(negWeightVal))
	binary.BigEndian.PutUint16(negWeight[4:6], 0)
	binary.BigEndian.PutUint16(negWeight[6:8], 4)
	binary.BigEndian.PutUint16(negWeight[8:10], 5)
	gotNum, err := numCodec.Input(ctx, []model.Value{model.BytesVal(negWeight[:])}, CallBudget{OutputBytes: 1 << 20, MemoryBytes: 1 << 20})
	if err != nil || gotNum.StrVal != "0.00000005" {
		t.Fatalf("neg-weight numeric = %v, %v; want 0.00000005", gotNum, err)
	}
}

func TestWS8ArrayRandomEmptyAndZeroSample(t *testing.T) {
	ctx := t.Context()
	intLayout := model.TypeLayout{Type: model.Type{ID: 23, Modifier: -1, Storage: model.TypeInt64}}
	arrLayout := model.TypeLayout{Type: model.Type{ID: 1007, Modifier: -1, Storage: model.TypeArray}, Children: []model.TypeLayout{intLayout}}
	budget := CallBudget{OutputBytes: 1 << 20, MemoryBytes: 1 << 20, Native: model.NativeScalarRuntime{Random: &ws8TestRandom{}}}

	shuffle, err := ResolveTyped(ctx, 6215, []model.TypeLayout{arrLayout}, arrLayout, ResolveOptions{}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	empty := model.Value{Type: model.TypeArray}
	got, err := shuffle.Call(ctx, []model.Value{empty}, budget)
	if err != nil || got.Type != model.TypeArray || len(got.Dimensions) != 0 || len(got.ArrayVal) != 0 {
		t.Fatalf("array_shuffle(empty) = %#v, %v", got, err)
	}

	sample, err := ResolveTyped(ctx, 6216, []model.TypeLayout{arrLayout, intLayout}, arrLayout, ResolveOptions{}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	twoD := model.Value{
		Type:       model.TypeArray,
		Dimensions: []model.ArrayDimension{{Length: 2, LowerBound: 1}, {Length: 2, LowerBound: 1}},
		ArrayVal:   []model.Value{model.Int64Val(1), model.Int64Val(2), model.Int64Val(3), model.Int64Val(4)},
	}
	zeroSample, err := sample.Call(ctx, []model.Value{twoD, model.Int64Val(0)}, budget)
	if err != nil || len(zeroSample.Dimensions) != 0 || model.ValidateArrayShape(zeroSample.Dimensions, uint64(len(zeroSample.ArrayVal))) != nil {
		t.Fatalf("array_sample(2D, 0) = %#v, %v", zeroSample, err)
	}
}

func TestWS8ICULocaleValidationCacheBoundAndCollationIntrospection(t *testing.T) {
	ctx := t.Context()
	// WS8-3: UTF-8 expansion under ToLower ('İ' U+0130) must not panic.
	if _, _, err := ValidateICULocale("İ-u-"); err == nil {
		t.Fatal("expected error for invalid locale 'İ-u-'")
	} else {
		requireReplacementSQLState(t, err, "22023")
	}

	// WS8-13: icuCollationCache remains bounded at <= icuCollationCacheCap.
	for i := range icuCollationCacheCap + 64 {
		spec := ICUCollationSpec{
			ID:            model.CollationID(30000 + i),
			Name:          fmt.Sprintf("custom_%d", i),
			Locale:        fmt.Sprintf("en-US-x-t%d", i),
			Deterministic: true,
		}
		if _, err := getCompiledICUCollation(spec); err != nil {
			t.Fatalf("compile locale %q: %v", spec.Locale, err)
		}
	}
	icuCollationCache.mu.RLock()
	cacheLen := len(icuCollationCache.byKey)
	icuCollationCache.mu.RUnlock()
	if cacheLen > icuCollationCacheCap {
		t.Fatalf("icuCollationCache grew to %d, cap = %d", cacheLen, icuCollationCacheCap)
	}

	// WS8-14: pg_collation_for, pg_collation_is_visible, regcollation support ICU/user collations.
	customID := model.CollationID(25000)
	resolver := ws8TestCollationResolver{
		specs: map[model.CollationID]ICUCollationSpec{
			customID: {ID: customID, Name: "custom_icu", Locale: "en-US", Deterministic: true},
		},
	}
	textIn := model.TypeLayout{Type: model.Type{ID: 25, Modifier: -1, Storage: model.TypeString, Collation: CollationEnUSICU}}
	textOut := model.TypeLayout{Type: model.Type{ID: 25, Modifier: -1, Storage: model.TypeString}}
	collFor, err := ResolveTyped(ctx, 3162, []model.TypeLayout{textIn}, textOut, ResolveOptions{Collations: resolver}, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	gotName, err := collFor.Call(ctx, []model.Value{model.StringVal("a")}, CallBudget{OutputBytes: 1024, MemoryBytes: 1024})
	if err != nil || gotName.StrVal != "en-US-x-icu" {
		t.Fatalf("pg_collation_for(en-US-x-icu) = %v, %v", gotName, err)
	}
	regIn, err := Resolve(4193, ResolveOptions{Collations: resolver})
	if err != nil {
		t.Fatal(err)
	}
	gotOID, err := regIn.Call(ctx, []model.Value{model.StringVal(`"en-US-x-icu"`)}, CallBudget{OutputBytes: 1024, MemoryBytes: 1 << 20})
	if err != nil || model.CollationID(gotOID.IntVal) != CollationEnUSICU {
		t.Fatalf("regcollationin(en-US-x-icu) = %v, %v", gotOID, err)
	}
	regOut, err := Resolve(4194, ResolveOptions{Collations: resolver})
	if err != nil {
		t.Fatal(err)
	}
	gotOut, err := regOut.Call(ctx, []model.Value{model.Int64Val(int64(customID))}, CallBudget{OutputBytes: 1024, MemoryBytes: 1 << 20})
	if err != nil || gotOut.StrVal != "custom_icu" {
		t.Fatalf("regcollationout(custom) = %v, %v", gotOut, err)
	}
	vis, err := Resolve(3815, ResolveOptions{Collations: resolver})
	if err != nil {
		t.Fatal(err)
	}
	gotVis, err := vis.Call(ctx, []model.Value{model.Int64Val(int64(CollationEnUSICU))}, CallBudget{OutputBytes: 1024, MemoryBytes: 1 << 20})
	if err != nil || gotVis.IntVal == 0 {
		t.Fatalf("pg_collation_is_visible(en-US-x-icu) = %v, %v", gotVis, err)
	}
}

func TestWS8JSONPathAndFormatPicturePanicsAndEscapes(t *testing.T) {
	ctx := t.Context()
	// WS8-4: inferJSONPathDatetime("") must not panic.
	if got := inferJSONPathDatetime(""); got != "" {
		t.Fatalf("inferJSONPathDatetime(\"\") = %q, want empty", got)
	}

	// WS8-5: trailing FM/TM/FX must not panic or loop infinitely.
	if got, err := nativeFormatDatePicture(0, "FM", namedTimeZone{}, false, nativeTestFormatLocale); err != nil || got != "" {
		t.Fatalf("date FM = %q, %v", got, err)
	}
	if got, err := nativeFormatIntervalPictureBudgeted(ctx, model.Interval{Days: 1}, "FM", CallBudget{OutputBytes: 1024, MemoryBytes: 1024}); err != nil || got != "" {
		t.Fatalf("interval FM = %q, %v", got, err)
	}
	if _, err := nativeParseDatePicture("2025", "YYYYFM", nativeTestFormatLocale); err != nil {
		t.Fatalf("parse date YYYYFM: %v", err)
	}

	// WS8-6: UTF-8 shrinking runes ('ſ' U+017F, 'ı' U+0131) must not panic in number pictures.
	for _, pic := range []string{"ſ9", "ı9", "9ſ"} {
		if _, err := nativeFormatNumberPicture("1", pic, nativeTestFormatLocale); err != nil {
			t.Fatalf("format number %q: %v", pic, err)
		}
	}
	if got, err := nativeParseNumberPicture("ſ1", "ſ9", nativeTestFormatLocale); err != nil || got != "1" {
		t.Fatalf("parse number ſ9 = %q, %v", got, err)
	}
	// Verify MemoryBytes==0 with OutputBytes>0 works and negative OutputBytes returns 22023.
	if got, err := nativeFormatNumberPictureBudgeted(ctx, "42", "99", nativeTestFormatLocale, CallBudget{OutputBytes: 1024}); err != nil || got != " 42" {
		t.Fatalf("format number MemoryBytes=0 = %q, %v", got, err)
	}
	if got, err := nativeParseNumberPictureBudgeted(ctx, "42", "99", nativeTestFormatLocale, CallBudget{OutputBytes: 1024}); err != nil || got != "42" {
		t.Fatalf("parse number MemoryBytes=0 = %q, %v", got, err)
	}
	if _, err := nativeFormatNumberPictureBudgeted(ctx, "42", "99", nativeTestFormatLocale, CallBudget{OutputBytes: -1}); err == nil {
		t.Fatal("expected error for negative OutputBytes")
	} else {
		requireReplacementSQLState(t, err, "22023")
	}

	// WS8-16: JSONPath multi-byte escapes, NUL in unquoted, and bounded hex literals.
	if p, err := CompileJSONPath(ctx, `$."\é"`, 1<<16); err != nil || p.String() != `$."é"` {
		t.Fatalf("quoted multi-byte escape = %v, %v", p, err)
	}
	if p, err := CompileJSONPath(ctx, `$.\é`, 1<<16); err != nil || p.String() != `$."é"` {
		t.Fatalf("unquoted multi-byte escape = %v, %v", p, err)
	}
	if _, err := CompileJSONPath(ctx, "$.\\\x00a", 1<<16); err == nil {
		t.Fatal("expected error for NUL escape in unquoted jsonpath")
	} else {
		requireReplacementSQLState(t, err, "22P02")
	}
	if _, err := CompileJSONPath(ctx, "$.\"\\\x00\"", 1<<16); err == nil {
		t.Fatal("expected error for NUL escape in quoted jsonpath")
	} else {
		requireReplacementSQLState(t, err, "22P02")
	}
	_, err := CompileJSONPath(ctx, "0x"+strings.Repeat("f", 20000), 1<<20)
	requireReplacementSQLState(t, err, "54000")

	// WS8-22: ResolveJSONTable validates ordinality output column bounds.
	rootPlan, err := CompileJSONPath(ctx, "$", 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	rootWire, err := EncodeJSONPathBinary(ctx, rootPlan, 1<<16)
	if err != nil {
		t.Fatal(err)
	}
	jsonbLayout := model.TypeLayout{Type: model.Type{ID: 3802, Modifier: -1, Storage: model.TypeJSONB}}
	rowLayout := model.TypeLayout{
		Type:     model.Type{ID: 2249, Modifier: -1, Storage: model.TypeComposite},
		Children: []model.TypeLayout{{Type: model.Type{ID: 20, Modifier: -1, Storage: model.TypeInt64}}},
	}
	_, err = ResolveJSONTable(ctx, JSONTableSpec{
		Root:    rootWire,
		Columns: []JSONTableColumnSpec{{Kind: JSONTableOrdinality, Output: 5}},
	}, []model.TypeLayout{jsonbLayout}, rowLayout, ResolveOptions{}, 1<<20)
	requireReplacementSQLState(t, err, "XX000")
}

func TestWS8FullTextHardeningUnnestAndISpell(t *testing.T) {
	ctx := t.Context()
	// WS8-7a: deep '!' chain rejected with 54001 instead of stack overflow.
	_, err := parseTSQuery(ctx, strings.Repeat("!", 600)+"a", 1<<20)
	requireReplacementSQLState(t, err, "54001")

	// WS8-7c: negated phrase with large distances runs in O(|L|+|R|) and enforces memory budget.
	vec, err := parseTSVector(ctx, "'a':1", 4096)
	if err != nil {
		t.Fatal(err)
	}
	q, err := parseTSQuery(ctx, "!x <16384> !y <16384> !z <16384> !w <16384> !v", 4096)
	if err != nil {
		t.Fatal(err)
	}
	_, err = fullTextMatchBudgeted(ctx, model.BytesVal(vec), model.BytesVal(q), CallBudget{MemoryBytes: 1024})
	requireReplacementSQLState(t, err, "54000")
	matched, err := fullTextMatchBudgeted(ctx, model.BytesVal(vec), model.BytesVal(q), CallBudget{MemoryBytes: 16 << 20})
	if err != nil || matched.IntVal == 0 {
		t.Fatalf("negated phrase match = %v, %v; want true", matched, err)
	}

	// WS8-11: unnest(tsvector) weight order is DCBA (A=3, B=2, C=1, D=0).
	wVec, err := parseTSVector(ctx, "'w':1A,2B,3C,4D", 4096)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := prepareTSVectorRows(ctx, wVec)
	if err != nil || len(rows) != 1 || len(rows[0][2].ArrayVal) != 4 {
		t.Fatalf("unnest(tsvector) = %#v, %v", rows, err)
	}
	wantWeights := []string{"A", "B", "C", "D"}
	for i, want := range wantWeights {
		if got := rows[0][2].ArrayVal[i].StrVal; got != want {
			t.Fatalf("weight[%d] = %q, want %q", i, got, want)
		}
	}

	// WS8-15: ISpell conditionMatches 'x*' and decodeFlags overflow.
	affix, err := newIspellAffix("A", 0, "a*", "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if affix.conditionMatches("xxxx") {
		t.Fatal("conditionMatches(\"xxxx\") matched [a*]")
	}
	if !affix.conditionMatches("aaaa") {
		t.Fatal("conditionMatches(\"aaaa\") failed [a*]")
	}
	dict := &nativeIspellDictionary{useAliases: true, aliases: []string{"", "AB"}}
	if got := dict.decodeFlags("99999999999999999999"); got != nil {
		t.Fatalf("overflow alias flags = %v, want nil", got)
	}

	// WS8-23: decodeTSVector rejects wire pos 0; tsRankWeights rejects negative and NaN.
	wirePosZero := []byte{0, 0, 0, 1, 'a', 0, 0, 1, 0, 0}
	_, err = decodeTSVector(ctx, wirePosZero)
	requireReplacementSQLState(t, err, "22P03")

	negWeight := model.Value{
		Type:     model.TypeArray,
		ArrayVal: []model.Value{model.Float64Val(-0.1), model.Float64Val(0.2), model.Float64Val(0.4), model.Float64Val(1.0)},
	}
	_, err = tsRankWeights(&negWeight)
	requireReplacementSQLState(t, err, "22023")
	nanWeight := model.Value{
		Type:     model.TypeArray,
		ArrayVal: []model.Value{model.Float64Val(math.NaN()), model.Float64Val(0.2), model.Float64Val(0.4), model.Float64Val(1.0)},
	}
	_, err = tsRankWeights(&nanWeight)
	requireReplacementSQLState(t, err, "22023")
}

func TestWS8RegexpReDoSRangeFoldingAndCollations(t *testing.T) {
	ctx := t.Context()
	budget := CallBudget{OutputBytes: 1 << 20, MemoryBytes: 8 << 20}
	// WS8-8: ReDoS pattern completes rapidly on both RE2 boolean path and NFA capture path.
	evil := strings.Repeat("a", 30)
	opCall, err := Resolve(1254, ResolveOptions{Collation: 950})
	if err != nil {
		t.Fatal(err)
	}
	res, err := opCall.Call(ctx, []model.Value{model.StringVal(evil), model.StringVal("(a+)+b")}, budget)
	if err != nil || res.IntVal != 0 {
		t.Fatalf("ReDoS boolean match = %v, %v; want false", res, err)
	}
	matchCall, err := Resolve(3396, ResolveOptions{Collation: 950})
	if err != nil {
		t.Fatal(err)
	}
	mRes, err := matchCall.Call(ctx, []model.Value{model.StringVal(evil), model.StringVal("(a+)+b")}, budget)
	if err != nil || !mRes.IsNull {
		t.Fatalf("ReDoS capture match = %v, %v; want null", mRes, err)
	}
	// Nested counted repeats must bypass RE2 expansion (preventing syntax.Simplify OOM) and evaluate safely.
	nestedRepeat := "(((a{255}){255}){255}){255}"
	prog, err := compileRegexp(ctx, nestedRepeat, regexpFlags{syntax: regexpARE}, budget.MemoryBytes)
	if err != nil {
		t.Fatalf("compile nested repeat: %v", err)
	}
	if prog.re2 != nil {
		t.Fatal("expected re2 == nil for multiplicatively expanding nested repeat")
	}
	nestedRes, err := opCall.Call(ctx, []model.Value{model.StringVal("aaa"), model.StringVal(nestedRepeat)}, budget)
	if err != nil || nestedRes.IntVal != 0 {
		t.Fatalf("nested repeat match = %v, %v; want false", nestedRes, err)
	}

	// WS8-19: case-insensitive char-class range folding ([Z-a], [A-z]) and RE2 newline/space fidelity.
	ciOp, err := Resolve(1238, ResolveOptions{Collation: 950})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		text, pattern string
		want          bool
	}{
		{"z", "[Z-a]", true},
		{"A", "[Z-a]", true},
		{"_", "[Z-a]", true},
		{"[", "[Z-a]", true},
		{"_", "[A-z]", true},
		{"b", "[Z-a]", false},
		{"a\nb", "(?n)^b$", true},
		{"a\nb", "(?n)a.b", false},
		{"a\nb", "(?p)^b$", false},
		{"a\nb", "(?p)a.b", false},
		{"a\nb", "(?w)^b$", true},
		{"a\nb", "(?w)a.b", true},
		{"\v", `\s`, true},
		{"\v", `\S`, false},
	} {
		got, err := ciOp.Call(ctx, []model.Value{model.StringVal(tc.text), model.StringVal(tc.pattern)}, budget)
		if err != nil || (got.IntVal != 0) != tc.want {
			t.Fatalf("%q ~* %q = %v, %v; want %t", tc.text, tc.pattern, got, err, tc.want)
		}
	}

	// WS8-20: pg_c_utf8 (962), ucs_basic (811), and ICU collations accepted by LIKE, regexp, and lower.
	for _, coll := range []model.CollationID{811, 962, CollationEnUSICU} {
		likeCall, err := Resolve(850, ResolveOptions{Collation: coll})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := likeCall.Call(ctx, []model.Value{model.StringVal("abc"), model.StringVal("a%")}, budget); err != nil {
			t.Fatalf("LIKE with collation %d: %v", coll, err)
		}
		reCall, err := Resolve(1254, ResolveOptions{Collation: coll})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := reCall.Call(ctx, []model.Value{model.StringVal("abc"), model.StringVal("^a")}, budget); err != nil {
			t.Fatalf("regexp with collation %d: %v", coll, err)
		}
		lowerCall, err := Resolve(870, ResolveOptions{Collation: coll})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := lowerCall.Call(ctx, []model.Value{model.StringVal("ABC")}, budget); err != nil {
			t.Fatalf("lower with collation %d: %v", coll, err)
		}
	}
}

func TestWS8UUIDRolesSizesSleepInRangeAndTypmod(t *testing.T) {
	ctx := t.Context()
	budget := CallBudget{
		OutputBytes: 1 << 20,
		MemoryBytes: 1 << 20,
		Temporal:    ws8TestTemporal{ts: 0}, // 2000-01-01T00:00:00Z
		Settings: ws8TestSettings{values: map[string]string{
			"supersql.active_role":  "role_alice",
			"session_authorization": "login_bob",
		}},
	}

	// WS8-9: UUID return type, RFC 9562 variant check, uuidv7 bounds.
	for _, id := range []model.FunctionID{3432, 6428, 6429} {
		call, err := Resolve(id, ResolveOptions{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := call.Call(ctx, nil, budget)
		if err != nil || got.Type != model.TypeUUID {
			t.Fatalf("uuid func %d = %#v, %v; want TypeUUID", id, got, err)
		}
	}
	extractTS, err := Resolve(6342, ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Non-RFC9562 variant (byte 8 = 0x00 instead of 0x80..0xbf) must return NULL.
	badVariant := model.Value{Type: model.TypeUUID, StrVal: "018f0000-0000-7000-0000-000000000000"}
	gotTS, err := extractTS.Call(ctx, []model.Value{badVariant}, budget)
	if err != nil || !gotTS.IsNull {
		t.Fatalf("uuid_extract_timestamp bad variant = %#v, %v; want NULL", gotTS, err)
	}
	uuidv7Shift, err := Resolve(6430, ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// Pre-1970 shift from 2000-01-01 (-40 years) must fail with 22008.
	_, err = uuidv7Shift.Call(ctx, []model.Value{{Type: model.TypeInterval, IntervalVal: model.Interval{Months: -480}}}, budget)
	requireReplacementSQLState(t, err, "22008")

	// WS8-10: current_user/getpgusername read supersql.active_role, session_user reads session_authorization.
	curUser, err := Resolve(745, ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotCur, err := curUser.Call(ctx, nil, budget)
	if err != nil || gotCur.StrVal != "role_alice" {
		t.Fatalf("current_user() = %v, %v; want role_alice", gotCur, err)
	}
	sessUser, err := Resolve(746, ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotSess, err := sessUser.Call(ctx, nil, budget)
	if err != nil || gotSess.StrVal != "login_bob" {
		t.Fatalf("session_user() = %v, %v; want login_bob", gotSess, err)
	}
	// Fallback when settings unset.
	// Callable.Call clamps OutputBytes to MemoryBytes, so both must be set.
	gotDefault, err := curUser.Call(ctx, nil, CallBudget{OutputBytes: 1024, MemoryBytes: 1024})
	if err != nil || gotDefault.StrVal != (model.Principal{}).Name() {
		t.Fatalf("default current_user() = %v, %v", gotDefault, err)
	}

	// WS8-17: pg_size_bytes('8192 PB'), pg_size_pretty(NaN/Inf), pg_sleep overflow, pg_sleep_until(-infinity).
	sizeBytes, err := Resolve(3334, ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = sizeBytes.Call(ctx, []model.Value{model.StringVal("8192 PB")}, budget)
	requireReplacementSQLState(t, err, "22003")

	sizePretty, err := Resolve(3166, ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, special := range []string{"NaN", "Infinity", "-Infinity"} {
		_, err = sizePretty.Call(ctx, []model.Value{{Type: model.TypeNumeric, StrVal: special}}, budget)
		requireReplacementSQLState(t, err, "22003")
	}

	sleepCall, err := Resolve(2626, ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// 1e10 s = 1e19 ns, unambiguously above 2^63 ns (no float rounding toward a valid huge timer).
	_, err = sleepCall.Call(ctx, []model.Value{model.Float64Val(1e10)}, budget)
	requireReplacementSQLState(t, err, "22023")

	sleepUntil, err := Resolve(3936, ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sleepUntil.Call(ctx, []model.Value{{Type: model.TypeTimestamp, IntVal: math.MinInt64}}, budget); err != nil {
		t.Fatalf("pg_sleep_until(-infinity): %v", err)
	}

	// WS8-18: in_range numeric NaN offset and float/numeric ±Inf semantics.
	inRangeNum, err := Resolve(4141, ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	numVal := func(s string) model.Value { return model.Value{Type: model.TypeNumeric, StrVal: s} }
	_, err = inRangeNum.Call(ctx, []model.Value{numVal("1"), numVal("1"), numVal("NaN"), model.BoolVal(false), model.BoolVal(true)}, budget)
	requireReplacementSQLState(t, err, "22013")
	// +Inf - +Inf with less=true -> true for finite, false for NaN.
	gotIR, err := inRangeNum.Call(ctx, []model.Value{numVal("1"), numVal("Infinity"), numVal("Infinity"), model.BoolVal(true), model.BoolVal(true)}, budget)
	if err != nil || gotIR.IntVal == 0 {
		t.Fatalf("numeric in_range(1, +Inf, +Inf, sub=true, less=true) = %v, %v; want true", gotIR, err)
	}
	gotIRNaN, err := inRangeNum.Call(ctx, []model.Value{numVal("NaN"), numVal("Infinity"), numVal("Infinity"), model.BoolVal(true), model.BoolVal(true)}, budget)
	if err != nil || gotIRNaN.IntVal != 0 {
		t.Fatalf("numeric in_range(NaN, +Inf, +Inf, sub=true, less=true) = %v, %v; want false", gotIRNaN, err)
	}

	inRangeFloat, err := Resolve(4139, ResolveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gotF, err := inRangeFloat.Call(ctx, []model.Value{model.Float64Val(1), model.Float64Val(math.Inf(1)), model.Float64Val(math.Inf(1)), model.BoolVal(true), model.BoolVal(true)}, budget)
	if err != nil || gotF.IntVal == 0 {
		t.Fatalf("float in_range(1, +Inf, +Inf, sub=true, less=true) = %v, %v; want true", gotF, err)
	}

	// WS8-21: parseTypeReference rejects numeric(0) and encodes 11-bit negative scale.
	if _, _, err := parseTypeReference(ctx, "numeric(0)", budget); err == nil {
		t.Fatal("expected error for numeric(0)")
	} else {
		requireReplacementSQLState(t, err, "22023")
	}
	_, gotMod, err := parseTypeReference(ctx, "numeric(10,-2)", budget)
	if err != nil {
		t.Fatalf("parseTypeReference(numeric(10,-2)): %v", err)
	}
	wantMod := int32(((10 << 16) | (-2 & 2047)) + 4)
	if gotMod != wantMod {
		t.Fatalf("numeric(10,-2) typmod = %d, want %d", gotMod, wantMod)
	}
}
