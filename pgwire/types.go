package pgwire

import (
	"database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Standard PostgreSQL type OIDs.
const (
	oidBool             uint32 = 16
	oidBytea            uint32 = 17
	oidChar             uint32 = 18
	oidName             uint32 = 19
	oidInt8             uint32 = 20
	oidInt2             uint32 = 21
	oidInt4             uint32 = 23
	oidText             uint32 = 25
	oidOID              uint32 = 26
	oidJSON             uint32 = 114
	oidJSONArray        uint32 = 199
	oidFloat4           uint32 = 700
	oidFloat8           uint32 = 701
	oidUnknown          uint32 = 705
	oidBoolArray        uint32 = 1000
	oidByteaArray       uint32 = 1001
	oidInt2Array        uint32 = 1005
	oidInt4Array        uint32 = 1007
	oidTextArray        uint32 = 1009
	oidBPCharArray      uint32 = 1014
	oidVarcharArray     uint32 = 1015
	oidInt8Array        uint32 = 1016
	oidFloat4Array      uint32 = 1021
	oidFloat8Array      uint32 = 1022
	oidOIDArray         uint32 = 1028
	oidBPChar           uint32 = 1042
	oidVarchar          uint32 = 1043
	oidDate             uint32 = 1082
	oidTime             uint32 = 1083
	oidTimestamp        uint32 = 1114
	oidTimestampArray   uint32 = 1115
	oidDateArray        uint32 = 1182
	oidTimestamptz      uint32 = 1184
	oidTimestamptzArray uint32 = 1185
	oidInterval         uint32 = 1186
	oidNumericArray     uint32 = 1231
	oidTimeTZ           uint32 = 1266
	oidBit              uint32 = 1560
	oidVarbit           uint32 = 1562
	oidNumeric          uint32 = 1700
	oidVoid             uint32 = 2278
	oidUUID             uint32 = 2950
	oidUUIDArray        uint32 = 2951
	oidJSONB            uint32 = 3802
	oidJSONBArray       uint32 = 3807

	formatText   int16 = 0
	formatBinary int16 = 1

	postgresEpochMicros int64 = 946684800000000

	pgDateEpochJulian        int64 = 2451545
	pgDateEndJulian          int64 = 2147483494
	pgMinDateDays            int64 = -pgDateEpochJulian
	pgMaxDateDaysEnd         int64 = pgDateEndJulian - pgDateEpochJulian
	pgMinTimestampMicros     int64 = -211813488000000000
	pgMaxTimestampMicrosEnd  int64 = 9223371331200000000
	pgMaxGoTimestamptzMicros int64 = (math.MaxInt64/1_000_000)*1_000_000 - 1 - postgresEpochMicros
	pgMicrosPerDay           int64 = 86_400_000_000
)

func typeSize(oid uint32) int16 {
	switch oid {
	case oidBool, oidChar:
		return 1
	case oidInt2:
		return 2
	case oidInt4, oidOID, oidFloat4, oidDate:
		return 4
	case oidInt8, oidFloat8, oidTime, oidTimestamp, oidTimestamptz:
		return 8
	case oidTimeTZ:
		return 12
	case oidInterval, oidUUID:
		return 16
	case oidName:
		return 64
	default:
		return -1
	}
}

func arrayElemOID(arrayOID uint32) (uint32, bool) {
	switch arrayOID {
	case oidBoolArray:
		return oidBool, true
	case oidByteaArray:
		return oidBytea, true
	case oidInt2Array:
		return oidInt2, true
	case oidInt4Array:
		return oidInt4, true
	case oidTextArray:
		return oidText, true
	case oidBPCharArray:
		return oidBPChar, true
	case oidVarcharArray:
		return oidVarchar, true
	case oidInt8Array:
		return oidInt8, true
	case oidFloat4Array:
		return oidFloat4, true
	case oidFloat8Array:
		return oidFloat8, true
	case oidOIDArray:
		return oidOID, true
	case oidNumericArray:
		return oidNumeric, true
	case oidDateArray:
		return oidDate, true
	case oidTimestampArray:
		return oidTimestamp, true
	case oidTimestamptzArray:
		return oidTimestamptz, true
	case oidUUIDArray:
		return oidUUID, true
	case oidJSONArray:
		return oidJSON, true
	case oidJSONBArray:
		return oidJSONB, true
	default:
		return 0, false
	}
}

func elemToArrayOID(elemOID uint32) uint32 {
	switch elemOID {
	case oidBool:
		return oidBoolArray
	case oidBytea:
		return oidByteaArray
	case oidInt2:
		return oidInt2Array
	case oidInt4:
		return oidInt4Array
	case oidText:
		return oidTextArray
	case oidBPChar:
		return oidBPCharArray
	case oidVarchar:
		return oidVarcharArray
	case oidInt8:
		return oidInt8Array
	case oidFloat4:
		return oidFloat4Array
	case oidFloat8:
		return oidFloat8Array
	case oidOID:
		return oidOIDArray
	case oidNumeric:
		return oidNumericArray
	case oidDate:
		return oidDateArray
	case oidTimestamp:
		return oidTimestampArray
	case oidTimestamptz:
		return oidTimestamptzArray
	case oidUUID:
		return oidUUIDArray
	case oidJSON:
		return oidJSONArray
	case oidJSONB:
		return oidJSONBArray
	default:
		return 0
	}
}

func typeNameToOID(name string, isArray bool) uint32 {
	base := strings.ToLower(strings.TrimSpace(name))
	if strings.HasPrefix(base, "_") {
		isArray = true
		base = base[1:]
	}
	var oid uint32
	switch base {
	case "bool", "boolean":
		oid = oidBool
	case "bytea":
		oid = oidBytea
	case "char":
		oid = oidChar
	case "name":
		oid = oidName
	case "int8", "bigint":
		oid = oidInt8
	case "int2", "smallint":
		oid = oidInt2
	case "int4", "int", "integer":
		oid = oidInt4
	case "text":
		oid = oidText
	case "oid":
		oid = oidOID
	case "json":
		oid = oidJSON
	case "float4", "real":
		oid = oidFloat4
	case "float8", "double precision":
		oid = oidFloat8
	case "bpchar", "character":
		oid = oidBPChar
	case "varchar", "character varying":
		oid = oidVarchar
	case "date":
		oid = oidDate
	case "time", "time without time zone":
		oid = oidTime
	case "timetz", "time with time zone":
		oid = oidTimeTZ
	case "timestamp", "timestamp without time zone":
		oid = oidTimestamp
	case "timestamptz", "timestamp with time zone":
		oid = oidTimestamptz
	case "interval":
		oid = oidInterval
	case "bit":
		oid = oidBit
	case "varbit", "bit varying":
		oid = oidVarbit
	case "numeric", "decimal":
		oid = oidNumeric
	case "uuid":
		oid = oidUUID
	case "jsonb":
		oid = oidJSONB
	default:
		return 0
	}
	if isArray {
		return elemToArrayOID(oid)
	}
	return oid
}

// supportsBinaryOutput reports whether pgwire implements genuine PostgreSQL
// binary wire encoding for oid (as opposed to text-only fallback).
func supportsBinaryOutput(oid uint32) bool {
	if elemOID, isArr := arrayElemOID(oid); isArr {
		return supportsBinaryOutput(elemOID)
	}
	switch oid {
	case oidVoid, oidBool, oidBytea, oidInt2, oidInt4, oidInt8, oidOID,
		oidFloat4, oidFloat8, oidText, oidVarchar, oidBPChar, oidName, oidChar,
		oidJSON, oidUnknown, oidJSONB, oidUUID, oidDate, oidTime, oidTimeTZ,
		oidTimestamp, oidTimestamptz, oidInterval, oidBit, oidVarbit, oidNumeric:
		return true
	default:
		return false
	}
}

// decodeParam converts a wire-encoded parameter value into a driver.Value for
// CeriumSQL execution. raw == nil represents SQL NULL.
func decodeParam(oid uint32, format int16, raw []byte) (driver.Value, error) {
	if raw == nil {
		return nil, nil
	}
	if format == formatText {
		return decodeTextParam(oid, raw)
	}
	if format != formatBinary {
		return nil, &wireError{
			Severity: "ERROR",
			Code:     "08P01",
			Message:  fmt.Sprintf("unsupported parameter format code: %d", format),
		}
	}
	return decodeBinaryParam(oid, raw)
}

func decodeTextParam(oid uint32, raw []byte) (driver.Value, error) {
	s := string(raw)
	switch oid {
	case oidBytea:
		b, err := decodeByteaText(s)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P02", Message: err.Error()}
		}
		return b, nil
	case oidBool:
		b, err := parsePGBool(s)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P02", Message: err.Error()}
		}
		return b, nil
	case oidInt2:
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 16)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P02", Message: fmt.Sprintf("invalid input syntax for type smallint: %q", s)}
		}
		return int64(v), nil
	case oidInt4:
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 32)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P02", Message: fmt.Sprintf("invalid input syntax for type integer: %q", s)}
		}
		return int64(v), nil
	case oidInt8:
		v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P02", Message: fmt.Sprintf("invalid input syntax for type bigint: %q", s)}
		}
		return v, nil
	case oidFloat4:
		v, err := parsePGFloat(s, 32)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P02", Message: fmt.Sprintf("invalid input syntax for type real: %q", s)}
		}
		return v, nil
	case oidFloat8:
		v, err := parsePGFloat(s, 64)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P02", Message: fmt.Sprintf("invalid input syntax for type double precision: %q", s)}
		}
		return v, nil
	default:
		// Leaving text parameters as string allows CeriumSQL's binder to perform
		// exact context-sensitive type inference and typinput coercion (covering
		// date, timestamp, timestamptz, uuid, numeric, json, jsonb, arrays, and
		// untyped OID 0 parameters).
		return s, nil
	}
}

func decodeBinaryParam(oid uint32, raw []byte) (driver.Value, error) {
	if elemOID, isArr := arrayElemOID(oid); isArr {
		s, err := decodeBinaryArrayToText(elemOID, raw)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: err.Error()}
		}
		return s, nil
	}
	switch oid {
	case oidBool:
		if len(raw) != 1 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for bool: length %d", len(raw))}
		}
		return raw[0] != 0, nil
	case oidBytea:
		cp := make([]byte, len(raw))
		copy(cp, raw)
		return cp, nil
	case oidInt2:
		if len(raw) != 2 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for int2: length %d", len(raw))}
		}
		return int64(int16(binary.BigEndian.Uint16(raw))), nil
	case oidInt4:
		if len(raw) != 4 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for int4: length %d", len(raw))}
		}
		return int64(int32(binary.BigEndian.Uint32(raw))), nil
	case oidInt8:
		if len(raw) != 8 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for int8: length %d", len(raw))}
		}
		return int64(binary.BigEndian.Uint64(raw)), nil
	case oidOID:
		if len(raw) != 4 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for oid: length %d", len(raw))}
		}
		return int64(binary.BigEndian.Uint32(raw)), nil
	case oidFloat4:
		if len(raw) != 4 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for float4: length %d", len(raw))}
		}
		return float64(math.Float32frombits(binary.BigEndian.Uint32(raw))), nil
	case oidFloat8:
		if len(raw) != 8 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for float8: length %d", len(raw))}
		}
		return math.Float64frombits(binary.BigEndian.Uint64(raw)), nil
	case oidText, oidVarchar, oidBPChar, oidName, oidChar, oidJSON, oidUnknown, 0:
		return string(raw), nil
	case oidJSONB:
		if len(raw) < 1 || raw[0] != 1 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: "unsupported jsonb binary version"}
		}
		return string(raw[1:]), nil
	case oidUUID:
		if len(raw) != 16 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for uuid: length %d", len(raw))}
		}
		return formatUUIDBytes(raw), nil
	case oidDate:
		if len(raw) != 4 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for date: length %d", len(raw))}
		}
		days := int32(binary.BigEndian.Uint32(raw))
		switch days {
		case math.MaxInt32:
			return "infinity", nil
		case math.MinInt32:
			return "-infinity", nil
		default:
			if int64(days) < pgMinDateDays || int64(days) >= pgMaxDateDaysEnd {
				return nil, &wireError{Severity: "ERROR", Code: "22008", Message: "date out of range"}
			}
			return formatPGDateDays(int64(days)), nil
		}
	case oidTime:
		if len(raw) != 8 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for time: length %d", len(raw))}
		}
		micros := int64(binary.BigEndian.Uint64(raw))
		return formatPGTimeMicros(micros)
	case oidTimeTZ:
		if len(raw) != 12 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for timetz: length %d", len(raw))}
		}
		micros := int64(binary.BigEndian.Uint64(raw[0:8]))
		secondsWest := int32(binary.BigEndian.Uint32(raw[8:12]))
		timeStr, err := formatPGTimeMicros(micros)
		if err != nil {
			return nil, err
		}
		return timeStr + formatPGTimeTZOffset(secondsWest), nil
	case oidTimestamp:
		if len(raw) != 8 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for timestamp: length %d", len(raw))}
		}
		micros := int64(binary.BigEndian.Uint64(raw))
		switch micros {
		case math.MaxInt64:
			return "infinity", nil
		case math.MinInt64:
			return "-infinity", nil
		default:
			if micros < pgMinTimestampMicros || micros >= pgMaxTimestampMicrosEnd {
				return nil, &wireError{Severity: "ERROR", Code: "22008", Message: "timestamp out of range"}
			}
			return formatPGTimestampMicros(micros, false), nil
		}
	case oidTimestamptz:
		if len(raw) != 8 {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: fmt.Sprintf("incorrect binary data format for timestamptz: length %d", len(raw))}
		}
		micros := int64(binary.BigEndian.Uint64(raw))
		switch micros {
		case math.MaxInt64:
			return "infinity", nil
		case math.MinInt64:
			return "-infinity", nil
		default:
			if micros < pgMinTimestampMicros || micros >= pgMaxTimestampMicrosEnd {
				return nil, &wireError{Severity: "ERROR", Code: "22008", Message: "timestamp out of range"}
			}
			if micros > pgMaxGoTimestamptzMicros {
				return formatPGTimestampMicros(micros, true), nil
			}
			return time.UnixMicro(micros + postgresEpochMicros).UTC(), nil
		}
	case oidInterval:
		s, err := decodeBinaryInterval(raw)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: err.Error()}
		}
		return s, nil
	case oidBit, oidVarbit:
		s, err := decodeBinaryBit(raw)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: err.Error()}
		}
		return s, nil
	case oidNumeric:
		s, err := decodeBinaryNumeric(raw)
		if err != nil {
			return nil, &wireError{Severity: "ERROR", Code: "22P03", Message: err.Error()}
		}
		return s, nil
	default:
		return string(raw), nil
	}
}

// encodeResultValue encodes one driver.Value into PostgreSQL text (0) or binary (1)
// wire format for the column's OID. nil returns nil (encoded as -1 NULL on wire).
func encodeResultValue(oid uint32, format int16, val driver.Value) ([]byte, error) {
	if val == nil {
		return nil, nil
	}
	if format == formatBinary {
		return encodeBinaryValue(oid, val)
	}
	return encodeTextValue(oid, val)
}

func encodeTextValue(oid uint32, val driver.Value) ([]byte, error) {
	switch oid {
	case oidVoid:
		return []byte{}, nil
	case oidBool:
		b, err := coerceBool(val)
		if err != nil {
			return nil, err
		}
		if b {
			return []byte("t"), nil
		}
		return []byte("f"), nil
	case oidBytea:
		var raw []byte
		switch v := val.(type) {
		case []byte:
			raw = v
		case string:
			raw = []byte(v)
		default:
			return nil, fmt.Errorf("cannot encode %T as bytea", val)
		}
		out := make([]byte, 2+hex.EncodedLen(len(raw)))
		out[0] = '\\'
		out[1] = 'x'
		hex.Encode(out[2:], raw)
		return out, nil
	case oidInt2, oidInt4, oidInt8, oidOID:
		n, err := coerceInt64(val)
		if err != nil {
			return nil, err
		}
		return strconv.AppendInt(nil, n, 10), nil
	case oidFloat4:
		f, err := coerceFloat64(val)
		if err != nil {
			return nil, err
		}
		return []byte(formatPGFloat(f, 32)), nil
	case oidFloat8:
		f, err := coerceFloat64(val)
		if err != nil {
			return nil, err
		}
		return []byte(formatPGFloat(f, 64)), nil
	case oidDate:
		switch v := val.(type) {
		case string:
			return []byte(v), nil
		case []byte:
			cp := make([]byte, len(v))
			copy(cp, v)
			return cp, nil
		}
		t, err := coerceTime(val)
		if err != nil {
			return nil, err
		}
		d := pgDateToDays(int64(t.UTC().Year()), int64(t.UTC().Month()), int64(t.UTC().Day()))
		if d < pgMinDateDays || d >= pgMaxDateDaysEnd {
			return nil, &wireError{Severity: "ERROR", Code: "22008", Message: "date out of range"}
		}
		return []byte(formatPGDateDays(d)), nil
	case oidTimestamp:
		switch v := val.(type) {
		case string:
			return []byte(v), nil
		case []byte:
			cp := make([]byte, len(v))
			copy(cp, v)
			return cp, nil
		}
		t, err := coerceTime(val)
		if err != nil {
			return nil, err
		}
		return []byte(formatPGTimestamp(t.UTC(), false)), nil
	case oidTimestamptz:
		switch v := val.(type) {
		case string:
			return []byte(v), nil
		case []byte:
			cp := make([]byte, len(v))
			copy(cp, v)
			return cp, nil
		}
		t, err := coerceTime(val)
		if err != nil {
			return nil, err
		}
		return []byte(formatPGTimestamp(t.UTC(), true)), nil
	default:
		switch v := val.(type) {
		case string:
			return []byte(v), nil
		case []byte:
			cp := make([]byte, len(v))
			copy(cp, v)
			return cp, nil
		case bool:
			if v {
				return []byte("t"), nil
			}
			return []byte("f"), nil
		case int64:
			return strconv.AppendInt(nil, v, 10), nil
		case float64:
			return []byte(formatPGFloat(v, 64)), nil
		case time.Time:
			return []byte(formatPGTimestamp(v.UTC(), true)), nil
		default:
			return []byte(fmt.Sprint(v)), nil
		}
	}
}

func encodeBinaryValue(oid uint32, val driver.Value) ([]byte, error) {
	if elemOID, isArr := arrayElemOID(oid); isArr {
		s, err := coerceString(val)
		if err != nil {
			return nil, err
		}
		return encodeBinaryArrayFromText(elemOID, s)
	}
	switch oid {
	case oidVoid:
		return []byte{}, nil
	case oidBool:
		b, err := coerceBool(val)
		if err != nil {
			return nil, err
		}
		if b {
			return []byte{1}, nil
		}
		return []byte{0}, nil
	case oidBytea:
		switch v := val.(type) {
		case []byte:
			cp := make([]byte, len(v))
			copy(cp, v)
			return cp, nil
		case string:
			return decodeByteaText(v)
		default:
			return nil, fmt.Errorf("cannot encode %T as binary bytea", val)
		}
	case oidInt2:
		n, err := coerceInt64(val)
		if err != nil {
			return nil, err
		}
		var out [2]byte
		binary.BigEndian.PutUint16(out[:], uint16(int16(n)))
		return out[:], nil
	case oidInt4:
		n, err := coerceInt64(val)
		if err != nil {
			return nil, err
		}
		var out [4]byte
		binary.BigEndian.PutUint32(out[:], uint32(int32(n)))
		return out[:], nil
	case oidInt8:
		n, err := coerceInt64(val)
		if err != nil {
			return nil, err
		}
		var out [8]byte
		binary.BigEndian.PutUint64(out[:], uint64(n))
		return out[:], nil
	case oidOID:
		n, err := coerceInt64(val)
		if err != nil {
			return nil, err
		}
		var out [4]byte
		binary.BigEndian.PutUint32(out[:], uint32(n))
		return out[:], nil
	case oidFloat4:
		f, err := coerceFloat64(val)
		if err != nil {
			return nil, err
		}
		var out [4]byte
		binary.BigEndian.PutUint32(out[:], math.Float32bits(float32(f)))
		return out[:], nil
	case oidFloat8:
		f, err := coerceFloat64(val)
		if err != nil {
			return nil, err
		}
		var out [8]byte
		binary.BigEndian.PutUint64(out[:], math.Float64bits(f))
		return out[:], nil
	case oidText, oidVarchar, oidBPChar, oidName, oidChar, oidJSON, oidUnknown:
		s, err := coerceString(val)
		if err != nil {
			return nil, err
		}
		return []byte(s), nil
	case oidJSONB:
		s, err := coerceString(val)
		if err != nil {
			return nil, err
		}
		out := make([]byte, 1+len(s))
		out[0] = 1 // PostgreSQL JSONB binary format version 1
		copy(out[1:], s)
		return out, nil
	case oidUUID:
		s, err := coerceString(val)
		if err != nil {
			return nil, err
		}
		return parseUUIDBytes(s)
	case oidDate:
		var days int32
		switch v := val.(type) {
		case string:
			d, err := parsePGDateDays(v)
			if err != nil {
				return nil, err
			}
			days = d
		case []byte:
			d, err := parsePGDateDays(string(v))
			if err != nil {
				return nil, err
			}
			days = d
		case time.Time:
			d := pgDateToDays(int64(v.UTC().Year()), int64(v.UTC().Month()), int64(v.UTC().Day()))
			if d < pgMinDateDays || d >= pgMaxDateDaysEnd {
				return nil, &wireError{Severity: "ERROR", Code: "22008", Message: "date out of range"}
			}
			days = int32(d)
		default:
			t, err := coerceTime(val)
			if err != nil {
				return nil, err
			}
			d := pgDateToDays(int64(t.UTC().Year()), int64(t.UTC().Month()), int64(t.UTC().Day()))
			if d < pgMinDateDays || d >= pgMaxDateDaysEnd {
				return nil, &wireError{Severity: "ERROR", Code: "22008", Message: "date out of range"}
			}
			days = int32(d)
		}
		var out [4]byte
		binary.BigEndian.PutUint32(out[:], uint32(days))
		return out[:], nil
	case oidTime:
		s, err := coerceString(val)
		if err != nil {
			return nil, err
		}
		micros, err := parsePGTimeMicros(s)
		if err != nil {
			return nil, err
		}
		var out [8]byte
		binary.BigEndian.PutUint64(out[:], uint64(micros))
		return out[:], nil
	case oidTimeTZ:
		s, err := coerceString(val)
		if err != nil {
			return nil, err
		}
		return encodeBinaryTimeTZ(s)
	case oidTimestamp, oidTimestamptz:
		var micros int64
		switch v := val.(type) {
		case string:
			m, err := parsePGTimestampMicros(v)
			if err != nil {
				return nil, err
			}
			micros = m
		case []byte:
			m, err := parsePGTimestampMicros(string(v))
			if err != nil {
				return nil, err
			}
			micros = m
		case time.Time:
			m, err := timeToPGMicros(v)
			if err != nil {
				return nil, err
			}
			micros = m
		default:
			t, err := coerceTime(val)
			if err != nil {
				return nil, err
			}
			m, err := timeToPGMicros(t)
			if err != nil {
				return nil, err
			}
			micros = m
		}
		var out [8]byte
		binary.BigEndian.PutUint64(out[:], uint64(micros))
		return out[:], nil
	case oidInterval:
		s, err := coerceString(val)
		if err != nil {
			return nil, err
		}
		return encodeBinaryInterval(s)
	case oidBit, oidVarbit:
		s, err := coerceString(val)
		if err != nil {
			return nil, err
		}
		return encodeBinaryBit(s)
	case oidNumeric:
		s, err := coerceString(val)
		if err != nil {
			return nil, err
		}
		return encodeBinaryNumeric(s)
	default:
		return nil, &wireError{
			Severity: "ERROR",
			Code:     "0A000",
			Message:  fmt.Sprintf("binary output format not supported for type OID %d", oid),
		}
	}
}

// --- Coercion & formatting helpers ---

func coerceBool(val driver.Value) (bool, error) {
	switch v := val.(type) {
	case bool:
		return v, nil
	case int64:
		return v != 0, nil
	case string:
		return parsePGBool(v)
	case []byte:
		return parsePGBool(string(v))
	default:
		return false, fmt.Errorf("cannot coerce %T to bool", val)
	}
}

func parsePGBool(s string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "t", "true", "y", "yes", "on", "1":
		return true, nil
	case "f", "false", "n", "no", "off", "0":
		return false, nil
	default:
		return false, fmt.Errorf("invalid input syntax for type boolean: %q", s)
	}
}

func coerceInt64(val driver.Value) (int64, error) {
	switch v := val.(type) {
	case int64:
		return v, nil
	case float64:
		return int64(v), nil
	case string:
		return strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	case []byte:
		return strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
	default:
		return 0, fmt.Errorf("cannot coerce %T to int64", val)
	}
}

func coerceFloat64(val driver.Value) (float64, error) {
	switch v := val.(type) {
	case float64:
		return v, nil
	case int64:
		return float64(v), nil
	case string:
		return parsePGFloat(v, 64)
	case []byte:
		return parsePGFloat(string(v), 64)
	default:
		return 0, fmt.Errorf("cannot coerce %T to float64", val)
	}
}

func parsePGFloat(s string, bitSize int) (float64, error) {
	trimmed := strings.TrimSpace(s)
	switch strings.ToLower(trimmed) {
	case "nan":
		return math.NaN(), nil
	case "infinity", "+infinity", "inf", "+inf":
		return math.Inf(1), nil
	case "-infinity", "-inf":
		return math.Inf(-1), nil
	}
	return strconv.ParseFloat(trimmed, bitSize)
}

func formatPGFloat(f float64, bitSize int) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	default:
		return strconv.FormatFloat(f, 'g', -1, bitSize)
	}
}

func coerceString(val driver.Value) (string, error) {
	switch v := val.(type) {
	case string:
		return v, nil
	case []byte:
		return string(v), nil
	case int64:
		return strconv.FormatInt(v, 10), nil
	case float64:
		return formatPGFloat(v, 64), nil
	case bool:
		if v {
			return "t", nil
		}
		return "f", nil
	case time.Time:
		return formatPGTimestamp(v.UTC(), true), nil
	default:
		return fmt.Sprint(v), nil
	}
}

func coerceTime(val driver.Value) (time.Time, error) {
	switch v := val.(type) {
	case time.Time:
		return v, nil
	case string:
		return parsePGTimeString(v)
	case []byte:
		return parsePGTimeString(string(v))
	default:
		return time.Time{}, fmt.Errorf("cannot coerce %T to time.Time", val)
	}
}

func parsePGTimeString(s string) (time.Time, error) {
	s = strings.TrimSpace(s)
	layouts := []string{
		time.RFC3339Nano,
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999-07:00",
		"2006-01-02 15:04:05.999999999-07",
		"2006-01-02 15:04:05.999999999",
		"2006-01-02 15:04:05Z07:00",
		"2006-01-02 15:04:05-07:00",
		"2006-01-02 15:04:05-07",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}
	for _, layout := range layouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse timestamp %q", s)
}

func formatPGTimestamp(t time.Time, withTZ bool) string {
	u := t.UTC()
	y, m, d := u.Date()
	bc := ""
	if y <= 0 {
		y = 1 - y
		bc = " BC"
	}
	us := u.Nanosecond() / 1000
	var base string
	if us == 0 {
		base = fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", y, int(m), d, u.Hour(), u.Minute(), u.Second())
	} else {
		frac := strings.TrimRight(fmt.Sprintf("%06d", us), "0")
		base = fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d.%s", y, int(m), d, u.Hour(), u.Minute(), u.Second(), frac)
	}
	if withTZ {
		return base + "+00" + bc
	}
	return base + bc
}

// pgDateToDays converts a proleptic Gregorian calendar date (astronomical year,
// where 0 == 1 BC) to signed days since PostgreSQL epoch 2000-01-01 using
// PostgreSQL's date2j formula.
func pgDateToDays(year, month, day int64) int64 {
	if month > 2 {
		month++
		year += 4800
	} else {
		month += 13
		year += 4799
	}
	century := year / 100
	julian := year*365 - 32167 + year/4 - century + century/4 + (7834*month)/256 + day
	return julian - pgDateEpochJulian
}

// pgDaysToDate converts signed days since 2000-01-01 to proleptic Gregorian
// (astronomical year where 0 == 1 BC, month 1..12, day 1..31) using
// PostgreSQL's j2date formula.
func pgDaysToDate(days int64) (year, month, day int64) {
	julian := uint32(days + pgDateEpochJulian + 32044)
	quad := julian / 146097
	extra := (julian-quad*146097)*4 + 3
	julian += 60 + quad*3 + extra/146097
	quad = julian / 1461
	julian -= quad * 1461
	year = int64(julian * 4 / 1461)
	if year != 0 {
		julian = (julian + 305) % 365
	} else {
		julian = (julian + 306) % 366
	}
	julian += 123
	year += int64(quad * 4)
	year -= 4800
	quad = julian * 2141 / 65536
	day = int64(julian - 7834*quad/256)
	month = int64((quad+10)%12 + 1)
	return
}

func formatPGDateDays(days int64) string {
	y, m, d := pgDaysToDate(days)
	if y <= 0 {
		return fmt.Sprintf("%04d-%02d-%02d BC", 1-y, m, d)
	}
	return fmt.Sprintf("%04d-%02d-%02d", y, m, d)
}

func formatPGTimestampMicros(micros int64, withTZ bool) string {
	days := micros / pgMicrosPerDay
	tod := micros % pgMicrosPerDay
	if tod < 0 {
		days--
		tod += pgMicrosPerDay
	}
	y, m, d := pgDaysToDate(days)
	bc := ""
	if y <= 0 {
		y = 1 - y
		bc = " BC"
	}
	h := tod / 3_600_000_000
	rem := tod % 3_600_000_000
	min := rem / 60_000_000
	rem %= 60_000_000
	sec := rem / 1_000_000
	us := rem % 1_000_000
	var base string
	if us == 0 {
		base = fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d", y, m, d, h, min, sec)
	} else {
		frac := strings.TrimRight(fmt.Sprintf("%06d", us), "0")
		base = fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d.%s", y, m, d, h, min, sec, frac)
	}
	if withTZ {
		return base + "+00" + bc
	}
	return base + bc
}

func timeToPGMicros(t time.Time) (int64, error) {
	u := t.UTC()
	days := pgDateToDays(int64(u.Year()), int64(u.Month()), int64(u.Day()))
	tod := int64(u.Hour())*3_600_000_000 + int64(u.Minute())*60_000_000 + int64(u.Second())*1_000_000 + int64(u.Nanosecond()/1000)
	return composePGTimestampMicros(days, tod)
}

func composePGTimestampMicros(days, todMicros int64) (int64, error) {
	if days < pgMinTimestampMicros/pgMicrosPerDay-2 || days > pgMaxTimestampMicrosEnd/pgMicrosPerDay+2 {
		return 0, &wireError{Severity: "ERROR", Code: "22008", Message: "timestamp out of range"}
	}
	base := days * pgMicrosPerDay
	if todMicros > 0 && base > math.MaxInt64-todMicros {
		return 0, &wireError{Severity: "ERROR", Code: "22008", Message: "timestamp out of range"}
	}
	if todMicros < 0 && base < math.MinInt64-todMicros {
		return 0, &wireError{Severity: "ERROR", Code: "22008", Message: "timestamp out of range"}
	}
	total := base + todMicros
	if total < pgMinTimestampMicros || total >= pgMaxTimestampMicrosEnd {
		return 0, &wireError{Severity: "ERROR", Code: "22008", Message: "timestamp out of range"}
	}
	return total, nil
}

func parsePGDatePart(datePart string, bc bool, allowTZSlack bool) (int64, error) {
	parts := strings.Split(datePart, "-")
	if len(parts) != 3 {
		return 0, fmt.Errorf("invalid date %q", datePart)
	}
	yu, err := parseUnsignedDigits(parts[0])
	if err != nil || yu < 1 {
		return 0, fmt.Errorf("invalid date year %q", datePart)
	}
	if allowTZSlack {
		if (!bc && yu > 294277) || (bc && yu > 4714) {
			return 0, &wireError{Severity: "ERROR", Code: "22008", Message: "timestamp out of range"}
		}
	} else {
		if (!bc && yu > 5874897) || (bc && yu > 4714) {
			return 0, &wireError{Severity: "ERROR", Code: "22008", Message: "date out of range"}
		}
	}
	mu, err := parseUnsignedDigits(parts[1])
	if err != nil || mu < 1 || mu > 12 {
		return 0, fmt.Errorf("invalid date month %q", datePart)
	}
	du, err := parseUnsignedDigits(parts[2])
	if err != nil || du < 1 || du > 31 {
		return 0, fmt.Errorf("invalid date day %q", datePart)
	}
	y := int64(yu)
	m := int64(mu)
	d := int64(du)
	if bc {
		y = 1 - y
	}
	days := pgDateToDays(y, m, d)
	if allowTZSlack {
		if days < pgMinTimestampMicros/pgMicrosPerDay-2 || days > pgMaxTimestampMicrosEnd/pgMicrosPerDay+2 {
			return 0, &wireError{Severity: "ERROR", Code: "22008", Message: "timestamp out of range"}
		}
	} else if days < pgMinDateDays || days >= pgMaxDateDaysEnd {
		return 0, &wireError{Severity: "ERROR", Code: "22008", Message: "date out of range"}
	}
	ry, rm, rd := pgDaysToDate(days)
	if ry != y || rm != m || rd != d {
		return 0, fmt.Errorf("invalid calendar date %q", datePart)
	}
	return days, nil
}

func parsePGDateDays(s string) (int32, error) {
	trimmed := strings.TrimSpace(s)
	switch strings.ToLower(trimmed) {
	case "infinity":
		return math.MaxInt32, nil
	case "-infinity":
		return math.MinInt32, nil
	}
	bc := false
	upper := strings.ToUpper(trimmed)
	if strings.HasSuffix(upper, " BC") {
		bc = true
		trimmed = strings.TrimSpace(trimmed[:len(trimmed)-3])
	}
	if idx := strings.IndexAny(trimmed, " Tt"); idx >= 0 {
		trimmed = trimmed[:idx]
	}
	days, err := parsePGDatePart(trimmed, bc, false)
	if err != nil {
		return 0, err
	}
	return int32(days), nil
}

func parsePGTimeZoneOffsetSeconds(tz string) (int32, error) {
	if tz == "" || tz == "Z" || tz == "z" {
		return 0, nil
	}
	sign := int64(1)
	switch tz[0] {
	case '+':
		sign = 1
	case '-':
		sign = -1
	default:
		return 0, fmt.Errorf("invalid timezone offset %q", tz)
	}
	rest := tz[1:]
	var h, m, sec uint64
	var err error
	if strings.Contains(rest, ":") {
		parts := strings.Split(rest, ":")
		if len(parts) < 2 || len(parts) > 3 {
			return 0, fmt.Errorf("invalid timezone offset %q", tz)
		}
		h, err = parseUnsignedDigits(parts[0])
		if err != nil {
			return 0, err
		}
		m, err = parseUnsignedDigits(parts[1])
		if err != nil {
			return 0, err
		}
		if len(parts) == 3 {
			sec, err = parseUnsignedDigits(parts[2])
			if err != nil {
				return 0, err
			}
		}
	} else {
		switch len(rest) {
		case 2:
			h, err = parseUnsignedDigits(rest)
		case 4:
			h, err = parseUnsignedDigits(rest[:2])
			if err == nil {
				m, err = parseUnsignedDigits(rest[2:4])
			}
		case 6:
			h, err = parseUnsignedDigits(rest[:2])
			if err == nil {
				m, err = parseUnsignedDigits(rest[2:4])
			}
			if err == nil {
				sec, err = parseUnsignedDigits(rest[4:6])
			}
		default:
			return 0, fmt.Errorf("invalid timezone offset %q", tz)
		}
		if err != nil {
			return 0, err
		}
	}
	if h > math.MaxInt32/3600 || m >= 60 || sec >= 60 {
		return 0, fmt.Errorf("invalid timezone offset %q", tz)
	}
	eastSeconds := sign * (int64(h)*3600 + int64(m)*60 + int64(sec))
	if eastSeconds < math.MinInt32 || eastSeconds > math.MaxInt32 {
		return 0, fmt.Errorf("timezone offset out of range %q", tz)
	}
	return int32(eastSeconds), nil
}

func parsePGTimestampMicros(s string) (int64, error) {
	trimmed := strings.TrimSpace(s)
	switch strings.ToLower(trimmed) {
	case "infinity":
		return math.MaxInt64, nil
	case "-infinity":
		return math.MinInt64, nil
	}
	bc := false
	upper := strings.ToUpper(trimmed)
	if strings.HasSuffix(upper, " BC") {
		bc = true
		trimmed = strings.TrimSpace(trimmed[:len(trimmed)-3])
	}
	sep := strings.IndexAny(trimmed, " Tt")
	if sep < 0 {
		days, err := parsePGDatePart(trimmed, bc, true)
		if err != nil {
			return 0, err
		}
		return composePGTimestampMicros(days, 0)
	}
	datePart := trimmed[:sep]
	timeAndTZ := strings.TrimSpace(trimmed[sep+1:])
	days, err := parsePGDatePart(datePart, bc, true)
	if err != nil {
		return 0, err
	}
	timePart := timeAndTZ
	tzPart := ""
	if tzIdx := strings.IndexAny(timeAndTZ, "+-Zz"); tzIdx >= 0 {
		timePart = timeAndTZ[:tzIdx]
		tzPart = timeAndTZ[tzIdx:]
	}
	todMicros, err := parsePGTimeMicros(timePart)
	if err != nil {
		return 0, err
	}
	eastSeconds, err := parsePGTimeZoneOffsetSeconds(tzPart)
	if err != nil {
		return 0, err
	}
	return composePGTimestampMicros(days, todMicros-int64(eastSeconds)*1_000_000)
}

func formatPGTimeMicros(micros int64) (string, error) {
	if micros < 0 || micros > pgMicrosPerDay {
		return "", &wireError{Severity: "ERROR", Code: "22008", Message: "time out of range"}
	}
	h := micros / 3_600_000_000
	rem := micros % 3_600_000_000
	m := rem / 60_000_000
	rem %= 60_000_000
	sec := rem / 1_000_000
	us := rem % 1_000_000
	if us == 0 {
		return fmt.Sprintf("%02d:%02d:%02d", h, m, sec), nil
	}
	frac := strings.TrimRight(fmt.Sprintf("%06d", us), "0")
	return fmt.Sprintf("%02d:%02d:%02d.%s", h, m, sec, frac), nil
}

func formatPGTimeTZOffset(secondsWest int32) string {
	east := -int64(secondsWest)
	sign := byte('+')
	if east < 0 {
		sign = '-'
		east = -east
	}
	h := east / 3600
	m := (east % 3600) / 60
	sec := east % 60
	if sec != 0 {
		return fmt.Sprintf("%c%02d:%02d:%02d", sign, h, m, sec)
	}
	if m != 0 {
		return fmt.Sprintf("%c%02d:%02d", sign, h, m)
	}
	return fmt.Sprintf("%c%02d", sign, h)
}

func encodeBinaryTimeTZ(s string) ([]byte, error) {
	trimmed := strings.TrimSpace(s)
	tzIdx := strings.IndexAny(trimmed, "+-Zz")
	if tzIdx < 0 {
		return nil, fmt.Errorf("invalid timetz %q", s)
	}
	micros, err := parsePGTimeMicros(trimmed[:tzIdx])
	if err != nil {
		return nil, err
	}
	eastSeconds, err := parsePGTimeZoneOffsetSeconds(trimmed[tzIdx:])
	if err != nil {
		return nil, err
	}
	secondsWest := -int64(eastSeconds)
	if secondsWest < math.MinInt32 || secondsWest > math.MaxInt32 {
		return nil, &wireError{Severity: "ERROR", Code: "22008", Message: "timetz offset out of range"}
	}
	var out [12]byte
	binary.BigEndian.PutUint64(out[0:8], uint64(micros))
	binary.BigEndian.PutUint32(out[8:12], uint32(int32(secondsWest)))
	return out[:], nil
}

func decodeBinaryBit(raw []byte) (string, error) {
	if len(raw) < 4 {
		return "", fmt.Errorf("incorrect binary data format for bit: length %d", len(raw))
	}
	bitLen := int(int32(binary.BigEndian.Uint32(raw[0:4])))
	if bitLen < 0 || int64(len(raw)-4) != (int64(bitLen)+7)/8 {
		return "", fmt.Errorf("incorrect binary bit length: bits=%d payload=%d", bitLen, len(raw)-4)
	}
	if bitLen%8 != 0 && raw[len(raw)-1]&byte((1<<(8-bitLen%8))-1) != 0 {
		return "", fmt.Errorf("invalid non-zero padding bits in binary bit string")
	}
	out := make([]byte, bitLen)
	for i := range bitLen {
		if (raw[4+i/8]>>(7-uint(i%8)))&1 != 0 {
			out[i] = '1'
		} else {
			out[i] = '0'
		}
	}
	return string(out), nil
}

func encodeBinaryBit(s string) ([]byte, error) {
	bitLen := len(s)
	if int64(bitLen) > math.MaxInt32-7 {
		return nil, &wireError{Severity: "ERROR", Code: "54000", Message: "bit string length exceeds maximum"}
	}
	byteLen := (bitLen + 7) / 8
	out := make([]byte, 4+byteLen)
	binary.BigEndian.PutUint32(out[0:4], uint32(bitLen))
	for i := range bitLen {
		switch s[i] {
		case '0':
		case '1':
			out[4+i/8] |= 1 << (7 - uint(i%8))
		default:
			return nil, fmt.Errorf("invalid bit string character %q", s[i])
		}
	}
	return out, nil
}

func decodeBinaryInterval(raw []byte) (string, error) {
	if len(raw) != 16 {
		return "", fmt.Errorf("incorrect binary data format for interval: length %d", len(raw))
	}
	micros := int64(binary.BigEndian.Uint64(raw[0:8]))
	days := int32(binary.BigEndian.Uint32(raw[8:12]))
	months := int32(binary.BigEndian.Uint32(raw[12:16]))
	if micros == math.MaxInt64 && days == math.MaxInt32 && months == math.MaxInt32 {
		return "infinity", nil
	}
	if micros == math.MinInt64 && days == math.MinInt32 && months == math.MinInt32 {
		return "-infinity", nil
	}
	var parts []string
	hadNeg := false
	years := int64(months) / 12
	remMonths := int64(months) % 12
	appendSignedPart := func(val int64, singular, plural string) {
		if val == 0 {
			return
		}
		prefix := ""
		if hadNeg && val > 0 {
			prefix = "+"
		}
		if val < 0 {
			hadNeg = true
		}
		unit := plural
		if val == 1 || val == -1 {
			unit = singular
		}
		parts = append(parts, fmt.Sprintf("%s%d %s", prefix, val, unit))
	}
	appendSignedPart(years, "year", "years")
	appendSignedPart(remMonths, "mon", "mons")
	appendSignedPart(int64(days), "day", "days")
	if micros != 0 || len(parts) == 0 {
		h := micros / 3_600_000_000
		rem := micros % 3_600_000_000
		m := rem / 60_000_000
		rem %= 60_000_000
		sec := rem / 1_000_000
		us := rem % 1_000_000
		absU := func(v int64) uint64 {
			if v < 0 {
				return uint64(-v)
			}
			return uint64(v)
		}
		prefix := ""
		if micros < 0 {
			prefix = "-"
		} else if hadNeg && micros > 0 {
			prefix = "+"
		}
		if us == 0 {
			parts = append(parts, fmt.Sprintf("%s%02d:%02d:%02d", prefix, absU(h), absU(m), absU(sec)))
		} else {
			frac := strings.TrimRight(fmt.Sprintf("%06d", absU(us)), "0")
			parts = append(parts, fmt.Sprintf("%s%02d:%02d:%02d.%s", prefix, absU(h), absU(m), absU(sec), frac))
		}
	}
	return strings.Join(parts, " "), nil
}

func encodeBinaryInterval(s string) ([]byte, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return nil, fmt.Errorf("invalid interval %q", s)
	}
	switch strings.ToLower(trimmed) {
	case "infinity":
		var out [16]byte
		binary.BigEndian.PutUint64(out[0:8], uint64(math.MaxInt64))
		binary.BigEndian.PutUint32(out[8:12], uint32(math.MaxInt32))
		binary.BigEndian.PutUint32(out[12:16], uint32(math.MaxInt32))
		return out[:], nil
	case "-infinity":
		var out [16]byte
		binary.BigEndian.PutUint64(out[0:8], 0x8000000000000000)
		binary.BigEndian.PutUint32(out[8:12], 0x80000000)
		binary.BigEndian.PutUint32(out[12:16], 0x80000000)
		return out[:], nil
	}

	var months, days, micros int64
	var err error
	if isISO8601Interval(trimmed) {
		months, days, micros, err = parseISO8601Interval(trimmed)
	} else {
		months, days, micros, err = parseTextInterval(trimmed)
	}
	if err != nil {
		return nil, err
	}
	if months < math.MinInt32 || months > math.MaxInt32 || days < math.MinInt32 || days > math.MaxInt32 {
		return nil, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
	}
	var out [16]byte
	binary.BigEndian.PutUint64(out[0:8], uint64(micros))
	binary.BigEndian.PutUint32(out[8:12], uint32(int32(days)))
	binary.BigEndian.PutUint32(out[12:16], uint32(int32(months)))
	return out[:], nil
}

func isISO8601Interval(s string) bool {
	if len(s) == 0 {
		return false
	}
	if s[0] == '+' || s[0] == '-' {
		s = s[1:]
	}
	return len(s) > 0 && (s[0] == 'P' || s[0] == 'p')
}

func parseISO8601Interval(s string) (months, days, micros int64, err error) {
	globalNeg := false
	rest := s
	if rest[0] == '-' {
		globalNeg = true
		rest = rest[1:]
	} else if rest[0] == '+' {
		rest = rest[1:]
	}
	if len(rest) < 2 || (rest[0] != 'P' && rest[0] != 'p') {
		return 0, 0, 0, fmt.Errorf("invalid ISO-8601 interval %q", s)
	}
	rest = rest[1:]
	inTime := false
	seenPart := false
	seenTimePart := false
	for i := 0; i < len(rest); {
		if rest[i] == 'T' || rest[i] == 't' {
			if inTime {
				return 0, 0, 0, fmt.Errorf("invalid ISO-8601 interval %q", s)
			}
			inTime = true
			i++
			continue
		}
		partNeg := globalNeg
		if rest[i] == '-' {
			partNeg = !partNeg
			i++
		} else if rest[i] == '+' {
			i++
		}
		numStart := i
		hasDot := false
		for i < len(rest) {
			b := rest[i]
			if b >= '0' && b <= '9' {
				i++
			} else if b == '.' && !hasDot {
				hasDot = true
				i++
			} else {
				break
			}
		}
		if i == numStart || i >= len(rest) {
			return 0, 0, 0, fmt.Errorf("invalid ISO-8601 interval %q", s)
		}
		numStr := rest[numStart:i]
		unit := rest[i]
		i++
		seenPart = true
		if inTime {
			seenTimePart = true
			switch unit {
			case 'H', 'h':
				if hasDot {
					return 0, 0, 0, fmt.Errorf("invalid ISO-8601 interval %q", s)
				}
				v, err := parseUnsignedDigits(numStr)
				if err != nil {
					return 0, 0, 0, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
				}
				if err := addScaledInterval(&micros, partNeg, v, 3_600_000_000); err != nil {
					return 0, 0, 0, err
				}
			case 'M', 'm':
				if hasDot {
					return 0, 0, 0, fmt.Errorf("invalid ISO-8601 interval %q", s)
				}
				v, err := parseUnsignedDigits(numStr)
				if err != nil {
					return 0, 0, 0, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
				}
				if err := addScaledInterval(&micros, partNeg, v, 60_000_000); err != nil {
					return 0, 0, 0, err
				}
			case 'S', 's':
				mag, err := parseUnsignedSecondsMicros(numStr)
				if err != nil {
					return 0, 0, 0, err
				}
				next, ok := addSignedUint64(micros, partNeg, mag)
				if !ok {
					return 0, 0, 0, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
				}
				micros = next
			default:
				return 0, 0, 0, fmt.Errorf("invalid ISO-8601 interval %q", s)
			}
		} else {
			if hasDot {
				return 0, 0, 0, fmt.Errorf("invalid ISO-8601 interval %q", s)
			}
			v, err := parseUnsignedDigits(numStr)
			if err != nil {
				return 0, 0, 0, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
			}
			switch unit {
			case 'Y', 'y':
				if err := addScaledInterval(&months, partNeg, v, 12); err != nil {
					return 0, 0, 0, err
				}
			case 'M', 'm':
				if err := addScaledInterval(&months, partNeg, v, 1); err != nil {
					return 0, 0, 0, err
				}
			case 'W', 'w':
				if err := addScaledInterval(&days, partNeg, v, 7); err != nil {
					return 0, 0, 0, err
				}
			case 'D', 'd':
				if err := addScaledInterval(&days, partNeg, v, 1); err != nil {
					return 0, 0, 0, err
				}
			default:
				return 0, 0, 0, fmt.Errorf("invalid ISO-8601 interval %q", s)
			}
		}
	}
	if !seenPart || (inTime && !seenTimePart) {
		return 0, 0, 0, fmt.Errorf("invalid ISO-8601 interval %q", s)
	}
	return months, days, micros, nil
}

func parseTextInterval(s string) (months, days, micros int64, err error) {
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return 0, 0, 0, fmt.Errorf("invalid interval %q", s)
	}
	if fields[0] == "@" {
		fields = fields[1:]
		if len(fields) == 0 {
			return 0, 0, 0, fmt.Errorf("invalid interval %q", s)
		}
	}
	ago := false
	if strings.EqualFold(fields[len(fields)-1], "ago") {
		ago = true
		fields = fields[:len(fields)-1]
		if len(fields) == 0 {
			return 0, 0, 0, fmt.Errorf("invalid interval %q", s)
		}
	}
	if len(fields) == 1 && fields[0] == "0" {
		return 0, 0, 0, nil
	}

	sqlStdNegDay := false
	for i := 0; i < len(fields); {
		tok := fields[i]
		if strings.Contains(tok, ":") {
			hasExplicitSign := strings.HasPrefix(tok, "-") || strings.HasPrefix(tok, "+")
			neg, mag, err := parseIntervalClockMicros(tok)
			if err != nil {
				return 0, 0, 0, err
			}
			if !hasExplicitSign && sqlStdNegDay {
				neg = true
			}
			if ago {
				neg = !neg
			}
			next, ok := addSignedUint64(micros, neg, mag)
			if !ok {
				return 0, 0, 0, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
			}
			micros = next
			sqlStdNegDay = false
			i++
			continue
		}
		if ymNeg, ymMonths, isYM, err := parseIntervalYearMonth(tok); isYM {
			if err != nil {
				return 0, 0, 0, err
			}
			if ago {
				ymNeg = !ymNeg
			}
			next, ok := addSignedUint64(months, ymNeg, ymMonths)
			if !ok {
				return 0, 0, 0, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
			}
			months = next
			sqlStdNegDay = false
			i++
			continue
		}
		// SQL standard bare day token preceding a clock token (e.g. "-3 4:05:06" or "+3 +4:05:06").
		if i+1 < len(fields) && strings.Contains(fields[i+1], ":") {
			neg, val, err := parseSignedUnsignedDigits(tok)
			if err != nil {
				return 0, 0, 0, fmt.Errorf("invalid interval %q", s)
			}
			sqlStdNegDay = neg
			if ago {
				neg = !neg
			}
			if err := addScaledInterval(&days, neg, val, 1); err != nil {
				return 0, 0, 0, err
			}
			i++
			continue
		}
		if i+1 >= len(fields) {
			return 0, 0, 0, fmt.Errorf("invalid interval %q", s)
		}
		sqlStdNegDay = false
		unit := strings.ToLower(fields[i+1])
		switch unit {
		case "sec", "secs", "second", "seconds":
			neg, rest := splitSign(tok)
			mag, err := parseUnsignedSecondsMicros(rest)
			if err != nil {
				return 0, 0, 0, err
			}
			if ago {
				neg = !neg
			}
			next, ok := addSignedUint64(micros, neg, mag)
			if !ok {
				return 0, 0, 0, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
			}
			micros = next
		default:
			neg, val, err := parseSignedUnsignedDigits(tok)
			if err != nil {
				return 0, 0, 0, fmt.Errorf("invalid interval %q", s)
			}
			if ago {
				neg = !neg
			}
			switch unit {
			case "year", "years", "yr", "yrs":
				if err := addScaledInterval(&months, neg, val, 12); err != nil {
					return 0, 0, 0, err
				}
			case "mon", "mons", "month", "months":
				if err := addScaledInterval(&months, neg, val, 1); err != nil {
					return 0, 0, 0, err
				}
			case "day", "days":
				if err := addScaledInterval(&days, neg, val, 1); err != nil {
					return 0, 0, 0, err
				}
			case "hour", "hours", "hr", "hrs":
				if err := addScaledInterval(&micros, neg, val, 3_600_000_000); err != nil {
					return 0, 0, 0, err
				}
			case "min", "mins", "minute", "minutes":
				if err := addScaledInterval(&micros, neg, val, 60_000_000); err != nil {
					return 0, 0, 0, err
				}
			default:
				return 0, 0, 0, fmt.Errorf("unsupported interval unit %q in %q", unit, s)
			}
		}
		i += 2
	}
	return months, days, micros, nil
}

func splitSign(s string) (neg bool, rest string) {
	if strings.HasPrefix(s, "-") {
		return true, s[1:]
	}
	if strings.HasPrefix(s, "+") {
		return false, s[1:]
	}
	return false, s
}

func parseUnsignedDigits(s string) (uint64, error) {
	if len(s) == 0 {
		return 0, fmt.Errorf("empty numeric field")
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("invalid numeric field %q", s)
		}
	}
	return strconv.ParseUint(s, 10, 64)
}

func parseSignedUnsignedDigits(s string) (bool, uint64, error) {
	neg, rest := splitSign(s)
	v, err := parseUnsignedDigits(rest)
	return neg, v, err
}

func parseFracMicros(frac string) (uint64, error) {
	if len(frac) == 0 {
		return 0, fmt.Errorf("empty fractional seconds")
	}
	for i := range len(frac) {
		if frac[i] < '0' || frac[i] > '9' {
			return 0, fmt.Errorf("invalid fractional seconds %q", frac)
		}
	}
	var us uint64
	for i := range 6 {
		us *= 10
		if i < len(frac) {
			us += uint64(frac[i] - '0')
		}
	}
	return us, nil
}

func parseUnsignedSecondsMicros(s string) (uint64, error) {
	var secPart, fracPart string
	hasDot := false
	if dot := strings.IndexByte(s, '.'); dot >= 0 {
		secPart = s[:dot]
		fracPart = s[dot+1:]
		hasDot = true
	} else {
		secPart = s
	}
	sec, err := parseUnsignedDigits(secPart)
	if err != nil {
		return 0, fmt.Errorf("invalid interval seconds %q", s)
	}
	var us uint64
	if hasDot {
		us, err = parseFracMicros(fracPart)
		if err != nil {
			return 0, fmt.Errorf("invalid interval fraction %q", s)
		}
	}
	scaled, ok := checkedMulUint64(sec, 1_000_000)
	if !ok || scaled > math.MaxUint64-us {
		return 0, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
	}
	return scaled + us, nil
}

func parseIntervalYearMonth(tok string) (neg bool, totalMonths uint64, isYM bool, err error) {
	neg, rest := splitSign(tok)
	dash := strings.IndexByte(rest, '-')
	if dash <= 0 || dash >= len(rest)-1 {
		return false, 0, false, nil
	}
	y, err := parseUnsignedDigits(rest[:dash])
	if err != nil {
		return false, 0, false, nil
	}
	m, err := parseUnsignedDigits(rest[dash+1:])
	if err != nil {
		return false, 0, true, fmt.Errorf("invalid interval year-month %q", tok)
	}
	ym, ok := checkedMulUint64(y, 12)
	if !ok || ym > math.MaxUint64-m {
		return false, 0, true, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
	}
	return neg, ym + m, true, nil
}

func parseIntervalClockMicros(tok string) (neg bool, total uint64, err error) {
	neg, clock := splitSign(tok)
	clockParts := strings.Split(clock, ":")
	if len(clockParts) < 2 || len(clockParts) > 3 {
		return false, 0, fmt.Errorf("invalid interval time %q", tok)
	}
	h, err := parseUnsignedDigits(clockParts[0])
	if err != nil {
		return false, 0, fmt.Errorf("invalid interval hour %q", tok)
	}
	m, err := parseUnsignedDigits(clockParts[1])
	if err != nil || m >= 60 {
		return false, 0, fmt.Errorf("invalid interval minute %q", tok)
	}
	var sec, us uint64
	if len(clockParts) == 3 {
		secPart := clockParts[2]
		if dot := strings.IndexByte(secPart, '.'); dot >= 0 {
			sec, err = parseUnsignedDigits(secPart[:dot])
			if err != nil || sec >= 60 {
				return false, 0, fmt.Errorf("invalid interval second %q", tok)
			}
			us, err = parseFracMicros(secPart[dot+1:])
			if err != nil {
				return false, 0, fmt.Errorf("invalid interval fraction %q", tok)
			}
		} else {
			sec, err = parseUnsignedDigits(secPart)
			if err != nil || sec >= 60 {
				return false, 0, fmt.Errorf("invalid interval second %q", tok)
			}
		}
	}
	remMicros := m*60_000_000 + sec*1_000_000 + us
	hMicros, ok := checkedMulUint64(h, 3_600_000_000)
	if !ok || hMicros > math.MaxUint64-remMicros {
		return false, 0, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
	}
	total = hMicros + remMicros
	if total > 1<<63 {
		return false, 0, &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
	}
	return neg, total, nil
}

func addScaledInterval(acc *int64, neg bool, val, scale uint64) error {
	mag, ok := checkedMulUint64(val, scale)
	if !ok {
		return &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
	}
	next, ok := addSignedUint64(*acc, neg, mag)
	if !ok {
		return &wireError{Severity: "ERROR", Code: "22008", Message: "interval out of range"}
	}
	*acc = next
	return nil
}

func checkedAddInt64(a, b int64) (int64, bool) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, false
	}
	return a + b, true
}

func checkedMulUint64(a, b uint64) (uint64, bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	if a > math.MaxUint64/b {
		return 0, false
	}
	return a * b, true
}

func addSignedUint64(acc int64, neg bool, mag uint64) (int64, bool) {
	if !neg {
		if mag > math.MaxInt64 {
			return 0, false
		}
		return checkedAddInt64(acc, int64(mag))
	}
	if mag == 1<<63 {
		if acc < 0 {
			return 0, false
		}
		return int64(uint64(acc) - mag), true
	}
	if mag > math.MaxInt64 {
		return 0, false
	}
	return checkedAddInt64(acc, -int64(mag))
}

func parsePGTimeMicros(s string) (int64, error) {
	s = strings.TrimSpace(s)
	parts := strings.Split(s, ":")
	if len(parts) < 2 || len(parts) > 3 {
		return 0, fmt.Errorf("invalid time %q", s)
	}
	h, err := parseUnsignedDigits(parts[0])
	if err != nil || h > 24 {
		return 0, &wireError{Severity: "ERROR", Code: "22008", Message: fmt.Sprintf("time out of range: %q", s)}
	}
	m, err := parseUnsignedDigits(parts[1])
	if err != nil || m >= 60 {
		return 0, &wireError{Severity: "ERROR", Code: "22008", Message: fmt.Sprintf("time out of range: %q", s)}
	}
	var sec, us uint64
	if len(parts) == 3 {
		secPart := parts[2]
		if dot := strings.IndexByte(secPart, '.'); dot >= 0 {
			sec, err = parseUnsignedDigits(secPart[:dot])
			if err != nil || sec >= 60 {
				return 0, &wireError{Severity: "ERROR", Code: "22008", Message: fmt.Sprintf("time out of range: %q", s)}
			}
			us, err = parseFracMicros(secPart[dot+1:])
			if err != nil {
				return 0, fmt.Errorf("invalid time %q", s)
			}
		} else {
			sec, err = parseUnsignedDigits(secPart)
			if err != nil || sec >= 60 {
				return 0, &wireError{Severity: "ERROR", Code: "22008", Message: fmt.Sprintf("time out of range: %q", s)}
			}
		}
	}
	total := int64(h)*3_600_000_000 + int64(m)*60_000_000 + int64(sec)*1_000_000 + int64(us)
	if total < 0 || total > pgMicrosPerDay {
		return 0, &wireError{Severity: "ERROR", Code: "22008", Message: fmt.Sprintf("time out of range: %q", s)}
	}
	return total, nil
}

// --- Bytea text codec ---

func decodeByteaText(s string) ([]byte, error) {
	if strings.HasPrefix(s, `\x`) || strings.HasPrefix(s, `\X`) {
		out, err := hex.DecodeString(s[2:])
		if err != nil {
			return nil, fmt.Errorf("invalid hex bytea: %w", err)
		}
		return out, nil
	}
	// Legacy PostgreSQL escape format.
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			out = append(out, s[i])
			continue
		}
		if i+1 >= len(s) {
			return nil, fmt.Errorf("invalid escape bytea: trailing backslash")
		}
		if s[i+1] == '\\' {
			out = append(out, '\\')
			i++
			continue
		}
		if i+3 < len(s) && s[i+1] >= '0' && s[i+1] <= '3' && s[i+2] >= '0' && s[i+2] <= '7' && s[i+3] >= '0' && s[i+3] <= '7' {
			val := (s[i+1]-'0')*64 + (s[i+2]-'0')*8 + (s[i+3] - '0')
			out = append(out, val)
			i += 3
			continue
		}
		return nil, fmt.Errorf("invalid escape sequence in bytea")
	}
	return out, nil
}

// --- UUID codec ---

func formatUUIDBytes(raw []byte) string {
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:16])
}

func parseUUIDBytes(s string) ([]byte, error) {
	cleaned := strings.TrimSpace(s)
	cleaned = strings.TrimPrefix(cleaned, "{")
	cleaned = strings.TrimSuffix(cleaned, "}")
	cleaned = strings.ReplaceAll(cleaned, "-", "")
	if len(cleaned) != 32 {
		return nil, fmt.Errorf("invalid uuid %q", s)
	}
	raw, err := hex.DecodeString(cleaned)
	if err != nil || len(raw) != 16 {
		return nil, fmt.Errorf("invalid uuid %q", s)
	}
	return raw, nil
}

// --- PostgreSQL Binary Numeric Codec ---

const (
	numericSignPos  uint16 = 0x0000
	numericSignNeg  uint16 = 0x4000
	numericSignNaN  uint16 = 0xC000
	numericSignPInf uint16 = 0xD000
	numericSignNInf uint16 = 0xF000

	// Conservative single-element decode caps (prevents per-element wire amplification).
	maxNumericDecodeWeight = 2000
	maxNumericDecodeDscale = 1000
	maxNumericTextBytes    = 200_000

	// PostgreSQL numeric encoding limits: up to 131072 integer digits and 16383 fractional digits.
	maxNumericEncodeIntDigits  = 131072
	maxNumericEncodeFracDigits = 16383
	maxNumericExpShift         = maxNumericEncodeIntDigits + maxNumericEncodeFracDigits

	// Cumulative decoded text budget across a binary array (prevents ~643x numeric[] OOM).
	maxBinaryArrayTextBytes = 16 << 20 // 16 MiB

	// PostgreSQL MAXDIM (maximum array nesting depth / dimensions).
	maxArrayDims = 6
)

func decodeBinaryNumeric(raw []byte) (string, error) {
	var b strings.Builder
	if err := decodeBinaryNumericInto(&b, raw, maxNumericTextBytes); err != nil {
		return "", err
	}
	return b.String(), nil
}

func decodeBinaryNumericInto(b *strings.Builder, raw []byte, maxBytes int) error {
	if len(raw) < 8 {
		return fmt.Errorf("numeric binary data too short: %d", len(raw))
	}
	ndigits := int(int16(binary.BigEndian.Uint16(raw[0:2])))
	weight := int(int16(binary.BigEndian.Uint16(raw[2:4])))
	sign := binary.BigEndian.Uint16(raw[4:6])
	dscale := int(binary.BigEndian.Uint16(raw[6:8]))
	if ndigits < 0 || len(raw)-8 != 2*ndigits {
		return fmt.Errorf("invalid numeric binary length: ndigits=%d len=%d", ndigits, len(raw))
	}
	switch sign {
	case numericSignNaN:
		if maxBytes >= 0 && len("NaN") > maxBytes {
			return fmt.Errorf("decoded numeric text exceeds remaining budget (%d bytes)", maxBytes)
		}
		b.WriteString("NaN")
		return nil
	case numericSignPInf:
		if maxBytes >= 0 && len("Infinity") > maxBytes {
			return fmt.Errorf("decoded numeric text exceeds remaining budget (%d bytes)", maxBytes)
		}
		b.WriteString("Infinity")
		return nil
	case numericSignNInf:
		if maxBytes >= 0 && len("-Infinity") > maxBytes {
			return fmt.Errorf("decoded numeric text exceeds remaining budget (%d bytes)", maxBytes)
		}
		b.WriteString("-Infinity")
		return nil
	case numericSignPos, numericSignNeg:
	default:
		return fmt.Errorf("invalid numeric sign: 0x%04x", sign)
	}
	if weight < -maxNumericDecodeWeight || weight > maxNumericDecodeWeight {
		return fmt.Errorf("numeric weight out of range: %d", weight)
	}
	if dscale < 0 || dscale > maxNumericDecodeDscale {
		return fmt.Errorf("numeric display scale out of range: %d", dscale)
	}
	for i := range ndigits {
		d := binary.BigEndian.Uint16(raw[8+2*i : 10+2*i])
		if d > 9999 {
			return fmt.Errorf("numeric base-10000 digit out of range: %d", d)
		}
	}

	// Compute exact rendered byte length BEFORE allocating or writing to b.
	renderedLen := 0
	if sign == numericSignNeg {
		renderedLen++
	}
	if ndigits == 0 || weight < 0 {
		renderedLen++
	} else {
		d0 := binary.BigEndian.Uint16(raw[8:10])
		switch {
		case d0 >= 1000:
			renderedLen += 4
		case d0 >= 100:
			renderedLen += 3
		case d0 >= 10:
			renderedLen += 2
		default:
			renderedLen++
		}
		renderedLen += weight * 4
	}
	if dscale > 0 {
		renderedLen += 1 + dscale
	}
	if renderedLen > maxNumericTextBytes {
		return fmt.Errorf("numeric text representation exceeds limit: %d bytes", renderedLen)
	}
	if maxBytes >= 0 && renderedLen > maxBytes {
		return fmt.Errorf("decoded numeric text (%d bytes) exceeds remaining budget (%d bytes)", renderedLen, maxBytes)
	}

	b.Grow(renderedLen)
	if sign == numericSignNeg {
		b.WriteByte('-')
	}
	var groupBuf [4]byte
	// Integer part: digits at positions i where (weight - i) >= 0.
	if ndigits == 0 || weight < 0 {
		b.WriteByte('0')
	} else {
		for idx := 0; idx <= weight; idx++ {
			var d uint16
			if idx < ndigits {
				d = binary.BigEndian.Uint16(raw[8+2*idx : 10+2*idx])
			}
			if idx == 0 {
				b.WriteString(strconv.FormatUint(uint64(d), 10))
			} else {
				groupBuf[0] = byte('0' + d/1000)
				groupBuf[1] = byte('0' + (d/100)%10)
				groupBuf[2] = byte('0' + (d/10)%10)
				groupBuf[3] = byte('0' + d%10)
				b.Write(groupBuf[:])
			}
		}
	}
	// Fractional part: dscale digits after decimal point.
	if dscale > 0 {
		b.WriteByte('.')
		rem := dscale
		fracGroups := (dscale + 3) / 4
		for g := 0; g < fracGroups; g++ {
			// Group g corresponds to 10000^(-(g+1)), i.e. index = weight + 1 + g.
			idx := weight + 1 + g
			var d uint16
			if idx >= 0 && idx < ndigits {
				d = binary.BigEndian.Uint16(raw[8+2*idx : 10+2*idx])
			}
			groupBuf[0] = byte('0' + d/1000)
			groupBuf[1] = byte('0' + (d/100)%10)
			groupBuf[2] = byte('0' + (d/10)%10)
			groupBuf[3] = byte('0' + d%10)
			if rem >= 4 {
				b.Write(groupBuf[:])
				rem -= 4
			} else {
				b.Write(groupBuf[:rem])
				rem = 0
			}
		}
	}
	return nil
}

func encodeBinaryNumeric(s string) ([]byte, error) {
	trimmed := strings.TrimSpace(s)
	switch strings.ToLower(trimmed) {
	case "nan":
		var out [8]byte
		binary.BigEndian.PutUint16(out[4:6], numericSignNaN)
		return out[:], nil
	case "infinity", "+infinity", "inf", "+inf":
		var out [8]byte
		binary.BigEndian.PutUint16(out[4:6], numericSignPInf)
		return out[:], nil
	case "-infinity", "-inf":
		var out [8]byte
		binary.BigEndian.PutUint16(out[4:6], numericSignNInf)
		return out[:], nil
	}
	sign := numericSignPos
	if strings.HasPrefix(trimmed, "-") {
		sign = numericSignNeg
		trimmed = trimmed[1:]
	} else if strings.HasPrefix(trimmed, "+") {
		trimmed = trimmed[1:]
	}
	// Handle scientific notation if present.
	expShift := 0
	if idx := strings.IndexAny(trimmed, "eE"); idx >= 0 {
		e, err := strconv.Atoi(trimmed[idx+1:])
		if err != nil {
			return nil, fmt.Errorf("invalid numeric %q", s)
		}
		if e < -maxNumericExpShift || e > maxNumericExpShift {
			return nil, fmt.Errorf("numeric exponent out of range: %d", e)
		}
		expShift = e
		trimmed = trimmed[:idx]
	}
	var intStr, fracStr string
	if dot := strings.IndexByte(trimmed, '.'); dot >= 0 {
		intStr = trimmed[:dot]
		fracStr = trimmed[dot+1:]
	} else {
		intStr = trimmed
	}
	if intStr == "" && fracStr == "" {
		return nil, fmt.Errorf("invalid numeric %q", s)
	}
	for i := 0; i < len(intStr); i++ {
		if intStr[i] < '0' || intStr[i] > '9' {
			return nil, fmt.Errorf("invalid numeric %q", s)
		}
	}
	for i := 0; i < len(fracStr); i++ {
		if fracStr[i] < '0' || fracStr[i] > '9' {
			return nil, fmt.Errorf("invalid numeric %q", s)
		}
	}
	// Strip leading zeros from integer part before exponent and precision checks.
	intStr = strings.TrimLeft(intStr, "0")

	// Apply scientific exponent shift into intStr / fracStr, enforcing PG numeric
	// bounds BEFORE allocating any zero-padding strings.
	if expShift != 0 {
		allLen := len(intStr) + len(fracStr)
		decPos := len(intStr) + expShift
		var newIntLen, newFracLen int
		if decPos <= 0 {
			newIntLen = 1
			newFracLen = -decPos + allLen
		} else if decPos >= allLen {
			newIntLen = decPos
			newFracLen = 0
		} else {
			newIntLen = decPos
			newFracLen = allLen - decPos
		}
		if newIntLen > maxNumericEncodeIntDigits {
			return nil, fmt.Errorf("numeric integer precision out of range: %d digits", newIntLen)
		}
		if newFracLen > maxNumericEncodeFracDigits {
			return nil, fmt.Errorf("numeric display scale out of range: %d digits", newFracLen)
		}
		all := intStr + fracStr
		if decPos <= 0 {
			intStr = "0"
			fracStr = strings.Repeat("0", -decPos) + all
		} else if decPos >= len(all) {
			intStr = all + strings.Repeat("0", decPos-len(all))
			fracStr = ""
		} else {
			intStr = all[:decPos]
			fracStr = all[decPos:]
		}
		intStr = strings.TrimLeft(intStr, "0")
	}
	if len(intStr) > maxNumericEncodeIntDigits {
		return nil, fmt.Errorf("numeric integer precision out of range: %d digits", len(intStr))
	}
	dscale := len(fracStr)
	if dscale > maxNumericEncodeFracDigits {
		return nil, fmt.Errorf("numeric display scale out of range: %d digits", dscale)
	}
	if intStr == "" {
		intStr = "0"
	}
	// Pad intStr on left to a multiple of 4 digits.
	if rem := len(intStr) % 4; rem != 0 {
		intStr = strings.Repeat("0", 4-rem) + intStr
	}
	// Pad fracStr on right to a multiple of 4 digits.
	if rem := len(fracStr) % 4; rem != 0 {
		fracStr = fracStr + strings.Repeat("0", 4-rem)
	}
	intGroups := len(intStr) / 4
	fracGroups := len(fracStr) / 4
	totalGroups := intGroups + fracGroups
	digits := make([]uint16, 0, totalGroups)
	for i := 0; i < len(intStr); i += 4 {
		v, err := strconv.ParseUint(intStr[i:i+4], 10, 16)
		if err != nil {
			return nil, fmt.Errorf("invalid numeric %q", s)
		}
		digits = append(digits, uint16(v))
	}
	for i := 0; i < len(fracStr); i += 4 {
		v, err := strconv.ParseUint(fracStr[i:i+4], 10, 16)
		if err != nil {
			return nil, fmt.Errorf("invalid numeric %q", s)
		}
		digits = append(digits, uint16(v))
	}
	weight := intGroups - 1
	// Strip leading zero groups.
	for len(digits) > 0 && digits[0] == 0 {
		digits = digits[1:]
		weight--
	}
	// Strip trailing zero groups.
	for len(digits) > 0 && digits[len(digits)-1] == 0 {
		digits = digits[:len(digits)-1]
	}
	if len(digits) == 0 {
		weight = 0
		sign = numericSignPos
	}
	// Validate wire header field ranges BEFORE casting to signed/unsigned 16-bit ints.
	if len(digits) > math.MaxInt16 {
		return nil, fmt.Errorf("numeric digit count out of range: %d", len(digits))
	}
	if weight < math.MinInt16 || weight > math.MaxInt16 {
		return nil, fmt.Errorf("numeric weight out of range: %d", weight)
	}
	if dscale < 0 || dscale > maxNumericEncodeFracDigits {
		return nil, fmt.Errorf("numeric display scale out of range: %d", dscale)
	}
	out := make([]byte, 8+2*len(digits))
	binary.BigEndian.PutUint16(out[0:2], uint16(len(digits)))
	binary.BigEndian.PutUint16(out[2:4], uint16(int16(weight)))
	binary.BigEndian.PutUint16(out[4:6], sign)
	binary.BigEndian.PutUint16(out[6:8], uint16(dscale))
	for i, d := range digits {
		binary.BigEndian.PutUint16(out[8+2*i:10+2*i], d)
	}
	return out, nil
}

// --- PostgreSQL Binary Array Codec ---

func decodeBinaryArrayToText(expectedElemOID uint32, raw []byte) (string, error) {
	if len(raw) < 12 {
		return "", fmt.Errorf("binary array header too short: %d", len(raw))
	}
	ndim := int(int32(binary.BigEndian.Uint32(raw[0:4])))
	// hasNull := binary.BigEndian.Uint32(raw[4:8])
	elemOID := binary.BigEndian.Uint32(raw[8:12])
	if elemOID == 0 {
		elemOID = expectedElemOID
	}
	if expectedElemOID != 0 && elemOID != expectedElemOID {
		return "", fmt.Errorf("binary array element OID mismatch: got %d, want %d", elemOID, expectedElemOID)
	}
	if _, isNestedArr := arrayElemOID(elemOID); isNestedArr {
		return "", fmt.Errorf("nested binary array element OID is not allowed: %d", elemOID)
	}
	if ndim == 0 {
		return "{}", nil
	}
	if ndim < 0 || ndim > maxArrayDims {
		return "", fmt.Errorf("invalid binary array ndim: %d", ndim)
	}
	pos := 12
	if len(raw)-pos < ndim*8 {
		return "", fmt.Errorf("binary array dimensions truncated")
	}
	// Every binary array element consumes at least a 4-byte length prefix.
	maxElems := uint64(len(raw)-(pos+ndim*8)) / 4
	dims := make([]int, ndim)
	var totalElems uint64 = 1
	for i := range ndim {
		dimLen := int64(int32(binary.BigEndian.Uint32(raw[pos : pos+4])))
		pos += 8 // skip dimLen + lbound
		if dimLen <= 0 {
			return "", fmt.Errorf("invalid array dimension length: %d", dimLen)
		}
		if uint64(dimLen) > maxElems || totalElems > maxElems/uint64(dimLen) {
			return "", fmt.Errorf("binary array element count exceeds payload size")
		}
		dims[i] = int(dimLen)
		totalElems *= uint64(dimLen)
	}
	// Each element renders to at least 1 byte plus a separator/brace (>= 2*totalElems + 1).
	if totalElems > (maxBinaryArrayTextBytes-1)/2 {
		return "", fmt.Errorf("binary array decoded text exceeds maximum size (%d bytes)", maxBinaryArrayTextBytes)
	}

	var b strings.Builder
	if err := streamBinaryArrayDims(&b, elemOID, raw, &pos, dims, 0, maxBinaryArrayTextBytes); err != nil {
		return "", err
	}
	return b.String(), nil
}

func streamBinaryArrayDims(b *strings.Builder, elemOID uint32, raw []byte, pos *int, dims []int, level int, maxBytes int) error {
	if b.Len()+1 > maxBytes {
		return fmt.Errorf("binary array decoded text exceeds maximum size (%d bytes)", maxBytes)
	}
	b.WriteByte('{')
	for i := 0; i < dims[level]; i++ {
		if i > 0 {
			if b.Len()+1 > maxBytes {
				return fmt.Errorf("binary array decoded text exceeds maximum size (%d bytes)", maxBytes)
			}
			b.WriteByte(',')
		}
		if level == len(dims)-1 {
			if err := streamBinaryArrayElem(b, elemOID, raw, pos, maxBytes); err != nil {
				return err
			}
		} else {
			if err := streamBinaryArrayDims(b, elemOID, raw, pos, dims, level+1, maxBytes); err != nil {
				return err
			}
		}
	}
	if b.Len()+1 > maxBytes {
		return fmt.Errorf("binary array decoded text exceeds maximum size (%d bytes)", maxBytes)
	}
	b.WriteByte('}')
	return nil
}

func streamBinaryArrayElem(b *strings.Builder, elemOID uint32, raw []byte, pos *int, maxBytes int) error {
	if len(raw)-*pos < 4 {
		return fmt.Errorf("binary array element length truncated")
	}
	elemLen := int(int32(binary.BigEndian.Uint32(raw[*pos : *pos+4])))
	*pos += 4
	if elemLen == -1 {
		if b.Len()+4 > maxBytes {
			return fmt.Errorf("binary array decoded text exceeds maximum size (%d bytes)", maxBytes)
		}
		b.WriteString("NULL")
		return nil
	}
	if elemLen < 0 || elemLen > len(raw)-*pos {
		return fmt.Errorf("binary array element payload truncated")
	}
	elemRaw := raw[*pos : *pos+elemLen]
	*pos += elemLen

	remaining := maxBytes - b.Len()
	if elemOID == oidNumeric {
		// Decode numeric directly into b, enforcing the remaining output budget BEFORE
		// allocating. Numeric text output never needs PostgreSQL array quoting.
		return decodeBinaryNumericInto(b, elemRaw, remaining)
	}
	// Pre-check variable-length types before allocating decoded copies.
	switch elemOID {
	case oidText, oidVarchar, oidBPChar, oidName, oidChar, oidJSON, oidUnknown, 0:
		if len(elemRaw) > remaining {
			return fmt.Errorf("binary array decoded text exceeds maximum size (%d bytes)", maxBytes)
		}
	case oidJSONB:
		if len(elemRaw) > 0 && len(elemRaw)-1 > remaining {
			return fmt.Errorf("binary array decoded text exceeds maximum size (%d bytes)", maxBytes)
		}
	case oidBytea:
		if int64(2)+int64(len(elemRaw))*2 > int64(remaining) {
			return fmt.Errorf("binary array decoded text exceeds maximum size (%d bytes)", maxBytes)
		}
	}

	val, err := decodeBinaryParam(elemOID, elemRaw)
	if err != nil {
		return err
	}
	textBytes, err := encodeTextValue(elemOID, val)
	if err != nil {
		return err
	}
	return writePGArrayElementBounded(b, string(textBytes), maxBytes)
}

func pgArrayElementEncodedLen(s string) (encodedLen int, needsQuote bool) {
	if s == "" || strings.EqualFold(s, "null") {
		needsQuote = true
	}
	extra := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '"', '\\':
			needsQuote = true
			extra++
		case '{', '}', ',', ' ', '\t', '\n', '\r':
			needsQuote = true
		}
	}
	if !needsQuote {
		return len(s), false
	}
	return len(s) + extra + 2, true
}

func writePGArrayElementBounded(b *strings.Builder, s string, maxBytes int) error {
	encodedLen, needsQuote := pgArrayElementEncodedLen(s)
	if encodedLen > maxBytes-b.Len() {
		return fmt.Errorf("binary array decoded text exceeds maximum size (%d bytes)", maxBytes)
	}
	if !needsQuote {
		b.WriteString(s)
		return nil
	}
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		if s[i] == '"' || s[i] == '\\' {
			b.WriteByte('\\')
		}
		b.WriteByte(s[i])
	}
	b.WriteByte('"')
	return nil
}

type pgArrayNode struct {
	isLeaf   bool
	isNull   bool
	val      string
	children []pgArrayNode
}

func encodeBinaryArrayFromText(elemOID uint32, text string) ([]byte, error) {
	s := strings.TrimSpace(text)
	// Strip optional dimension prefix like [1:3]=
	if strings.HasPrefix(s, "[") {
		if eq := strings.IndexByte(s, '='); eq >= 0 {
			s = s[eq+1:]
		}
	}
	if s == "{}" {
		var hdr [12]byte
		binary.BigEndian.PutUint32(hdr[0:4], 0) // ndim = 0
		binary.BigEndian.PutUint32(hdr[4:8], 0) // hasNull = 0
		binary.BigEndian.PutUint32(hdr[8:12], elemOID)
		return hdr[:], nil
	}
	pos := 0
	root, dims, err := parsePGArrayLiteralDepth(s, &pos, 1)
	if err != nil {
		return nil, err
	}
	if pos != len(s) {
		return nil, fmt.Errorf("unexpected trailing characters in array literal")
	}
	var leaves []pgArrayNode
	var collect func(n pgArrayNode)
	collect = func(n pgArrayNode) {
		if n.isLeaf {
			leaves = append(leaves, n)
			return
		}
		for _, ch := range n.children {
			collect(ch)
		}
	}
	collect(root)

	hasNull := uint32(0)
	for _, lf := range leaves {
		if lf.isNull {
			hasNull = 1
			break
		}
	}
	out := make([]byte, 12+8*len(dims))
	binary.BigEndian.PutUint32(out[0:4], uint32(len(dims)))
	binary.BigEndian.PutUint32(out[4:8], hasNull)
	binary.BigEndian.PutUint32(out[8:12], elemOID)
	for i, d := range dims {
		binary.BigEndian.PutUint32(out[12+8*i:16+8*i], uint32(d))
		binary.BigEndian.PutUint32(out[16+8*i:20+8*i], 1) // lbound = 1
	}
	var lenBuf [4]byte
	for _, lf := range leaves {
		if lf.isNull {
			binary.BigEndian.PutUint32(lenBuf[:], 0xFFFFFFFF)
			out = append(out, lenBuf[:]...)
			continue
		}
		// Decode element from its text form into a driver.Value, then encode binary.
		dv, err := decodeTextParam(elemOID, []byte(lf.val))
		if err != nil {
			return nil, err
		}
		enc, err := encodeBinaryValue(elemOID, dv)
		if err != nil {
			return nil, err
		}
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(enc)))
		out = append(out, lenBuf[:]...)
		out = append(out, enc...)
	}
	return out, nil
}

func parsePGArrayLiteral(s string, pos *int) (pgArrayNode, error) {
	node, _, err := parsePGArrayLiteralDepth(s, pos, 1)
	return node, err
}

func parsePGArrayLiteralDepth(s string, pos *int, depth int) (pgArrayNode, []int, error) {
	if depth > maxArrayDims {
		return pgArrayNode{}, nil, fmt.Errorf("array literal nesting depth exceeds maximum (%d)", maxArrayDims)
	}
	if *pos >= len(s) || s[*pos] != '{' {
		return pgArrayNode{}, nil, fmt.Errorf("expected '{' in array literal")
	}
	*pos++
	node := pgArrayNode{}
	if *pos < len(s) && s[*pos] == '}' {
		*pos++
		if depth > 1 {
			return pgArrayNode{}, nil, fmt.Errorf("empty sub-array is not allowed in multidimensional array literal")
		}
		return node, nil, nil
	}
	var childDims []int
	hasChildKind := false
	expectSubArray := false
	for {
		if *pos >= len(s) {
			return pgArrayNode{}, nil, fmt.Errorf("unterminated array literal")
		}
		if s[*pos] == '{' {
			if hasChildKind && !expectSubArray {
				return pgArrayNode{}, nil, fmt.Errorf("multidimensional array cannot mix scalar elements and sub-arrays")
			}
			child, subDims, err := parsePGArrayLiteralDepth(s, pos, depth+1)
			if err != nil {
				return pgArrayNode{}, nil, err
			}
			if !hasChildKind {
				hasChildKind = true
				expectSubArray = true
				childDims = subDims
			} else if !slices.Equal(subDims, childDims) {
				return pgArrayNode{}, nil, fmt.Errorf("multidimensional array must have sub-arrays with matching dimensions")
			}
			node.children = append(node.children, child)
		} else {
			if hasChildKind && expectSubArray {
				return pgArrayNode{}, nil, fmt.Errorf("multidimensional array cannot mix scalar elements and sub-arrays")
			}
			hasChildKind = true
			expectSubArray = false
			if s[*pos] == '"' {
				*pos++
				var b strings.Builder
				for {
					if *pos >= len(s) {
						return pgArrayNode{}, nil, fmt.Errorf("unterminated quoted element in array literal")
					}
					ch := s[*pos]
					*pos++
					if ch == '\\' {
						if *pos >= len(s) {
							return pgArrayNode{}, nil, fmt.Errorf("unterminated escape in array literal")
						}
						b.WriteByte(s[*pos])
						*pos++
						continue
					}
					if ch == '"' {
						break
					}
					b.WriteByte(ch)
				}
				node.children = append(node.children, pgArrayNode{isLeaf: true, val: b.String()})
			} else {
				start := *pos
				for *pos < len(s) && s[*pos] != ',' && s[*pos] != '}' {
					if s[*pos] == '{' {
						return pgArrayNode{}, nil, fmt.Errorf("unexpected '{' in unquoted array element")
					}
					*pos++
				}
				raw := s[start:*pos]
				if strings.EqualFold(raw, "NULL") {
					node.children = append(node.children, pgArrayNode{isLeaf: true, isNull: true})
				} else {
					node.children = append(node.children, pgArrayNode{isLeaf: true, val: raw})
				}
			}
		}
		if *pos >= len(s) {
			return pgArrayNode{}, nil, fmt.Errorf("unterminated array literal")
		}
		if s[*pos] == ',' {
			*pos++
			continue
		}
		if s[*pos] == '}' {
			*pos++
			dims := make([]int, 1+len(childDims))
			dims[0] = len(node.children)
			copy(dims[1:], childDims)
			return node, dims, nil
		}
		return pgArrayNode{}, nil, fmt.Errorf("unexpected character %q in array literal", s[*pos])
	}
}
