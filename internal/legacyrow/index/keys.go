package index

import (
	"bytes"
	"sync"

	"github.com/iotopo/etsdb/internal/legacyrow/encoding"
	"github.com/iotopo/etsdb/point"
)

// Separator is used between key components.
const Separator = '/'

// AllFieldName is the synthetic field name for time-series queries across all points.
const AllFieldName = "_all"

// BySeriesFieldName is the synthetic field name for the _by_series index (point versions).
const BySeriesFieldName = "_by_series"

// LatestFieldName is the synthetic field name prefix for latest-only indexes.
const LatestFieldName = "_latest"

// LatestAllFieldName is the synthetic field name for querying all latest points.
const LatestAllFieldName = "_latest_all"

// KeyBuilder builds index keys following the schema:
// {namespace}/{field_name}/{field_value_bytes}/{timestamp}/{table}
// Its methods are safe for concurrent use and return independent byte slices.
type KeyBuilder struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// NewKeyBuilder creates a new KeyBuilder.
func NewKeyBuilder() *KeyBuilder {
	return &KeyBuilder{}
}

// Reset clears the buffer for reuse.
func (kb *KeyBuilder) Reset() {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
}

// BuildKey constructs an index key for a field value.
func (kb *KeyBuilder) BuildKey(namespace, fieldName string, value point.Value, timestamp int64, table string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(EncodeValue(value))
	kb.buf.WriteByte(Separator)
	kb.buf.Write(encoding.EncodeTimestamp(timestamp))
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(table)
	return kb.copyBytes()
}

// BuildAllKey constructs the synthetic _all index key for time-series queries.
func (kb *KeyBuilder) BuildAllKey(namespace string, timestamp int64, table string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(AllFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(encoding.EncodeTimestamp(timestamp))
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(table)
	return kb.copyBytes()
}

// BuildPrefix constructs a prefix for scanning by namespace and field name.
func (kb *KeyBuilder) BuildPrefix(namespace, fieldName string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)
	return kb.copyBytes()
}

// BuildValuePrefix constructs a prefix for scanning by namespace, field name, and value.
func (kb *KeyBuilder) BuildValuePrefix(namespace, fieldName string, value point.Value) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(EncodeValue(value))
	kb.buf.WriteByte(Separator)
	return kb.copyBytes()
}

// BuildRangeStart constructs a range start key for time-bounded queries.
func (kb *KeyBuilder) BuildRangeStart(namespace, fieldName string, value point.Value, fromTimestamp int64) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(EncodeValue(value))
	kb.buf.WriteByte(Separator)
	kb.buf.Write(encoding.EncodeTimestamp(fromTimestamp))
	kb.buf.WriteByte(Separator)
	return kb.copyBytes()
}

// BuildRangeEnd constructs a range end key for time-bounded queries.
func (kb *KeyBuilder) BuildRangeEnd(namespace, fieldName string, value point.Value, toTimestamp int64) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(EncodeValue(value))
	kb.buf.WriteByte(Separator)
	kb.buf.Write(encoding.EncodeTimestamp(toTimestamp))
	kb.buf.WriteByte(Separator)
	// Use 0xFF to ensure we include all series IDs at this timestamp
	kb.buf.WriteByte(0xFF)
	return kb.copyBytes()
}

// BuildAllRangeStart constructs a range start for _all index queries.
func (kb *KeyBuilder) BuildAllRangeStart(namespace string, fromTimestamp int64) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(AllFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(encoding.EncodeTimestamp(fromTimestamp))
	kb.buf.WriteByte(Separator)
	return kb.copyBytes()
}

// BuildAllRangeEnd constructs a range end for _all index queries.
func (kb *KeyBuilder) BuildAllRangeEnd(namespace string, toTimestamp int64) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(AllFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(encoding.EncodeTimestamp(toTimestamp))
	kb.buf.WriteByte(Separator)
	kb.buf.WriteByte(0xFF)
	return kb.copyBytes()
}

// BuildBySeriesKey constructs a _by_series index key for point version lookups.
// Format: {namespace}/_by_series/{table}/{timestamp_8_bytes}
func (kb *KeyBuilder) BuildBySeriesKey(namespace, table string, timestamp int64) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(BySeriesFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(table)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(encoding.EncodeTimestamp(timestamp))
	return kb.copyBytes()
}

// BuildBySeriesPrefix constructs a prefix for scanning all versions of a point.
// Format: {namespace}/_by_series/{table}/
func (kb *KeyBuilder) BuildBySeriesPrefix(namespace, table string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(BySeriesFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(table)
	kb.buf.WriteByte(Separator)
	return kb.copyBytes()
}

// BuildBySeriesRangeStart constructs a range start for time-bounded _by_series queries.
func (kb *KeyBuilder) BuildBySeriesRangeStart(namespace, table string, fromTimestamp int64) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(BySeriesFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(table)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(encoding.EncodeTimestamp(fromTimestamp))
	return kb.copyBytes()
}

// BuildBySeriesRangeEnd constructs a range end for time-bounded _by_series queries.
func (kb *KeyBuilder) BuildBySeriesRangeEnd(namespace, table string, toTimestamp int64) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(BySeriesFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(table)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(encoding.EncodeTimestamp(toTimestamp))
	// Use 0xFF to ensure we include all entries at this timestamp
	kb.buf.WriteByte(0xFF)
	return kb.copyBytes()
}

// BuildLatestKey constructs a _latest index key for latest-version-only queries.
// Format: {namespace}/_latest/{field_name}/{encoded_value}/{table}
func (kb *KeyBuilder) BuildLatestKey(namespace, fieldName string, value point.Value, table string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(LatestFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(EncodeValue(value))
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(table)
	return kb.copyBytes()
}

// BuildLatestAllKey constructs the _latest_all index key.
// Format: {namespace}/_latest_all/{table}
func (kb *KeyBuilder) BuildLatestAllKey(namespace, table string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(LatestAllFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(table)
	return kb.copyBytes()
}

// BuildLatestPrefix constructs a prefix for scanning _latest indexes by field.
// Format: {namespace}/_latest/{field_name}/
func (kb *KeyBuilder) BuildLatestPrefix(namespace, fieldName string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(LatestFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)
	return kb.copyBytes()
}

// BuildLatestValuePrefix constructs a prefix for scanning _latest indexes by field and value.
// Format: {namespace}/_latest/{field_name}/{encoded_value}/
func (kb *KeyBuilder) BuildLatestValuePrefix(namespace, fieldName string, value point.Value) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(LatestFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.Write(EncodeValue(value))
	kb.buf.WriteByte(Separator)
	return kb.copyBytes()
}

// BuildLatestAllPrefix constructs a prefix for scanning all latest points.
// Format: {namespace}/_latest_all/
func (kb *KeyBuilder) BuildLatestAllPrefix(namespace string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(LatestAllFieldName)
	kb.buf.WriteByte(Separator)
	return kb.copyBytes()
}

// BuildLatestComparisonRangeStart constructs a range start for _latest comparison queries.
func (kb *KeyBuilder) BuildLatestComparisonRangeStart(namespace, fieldName string, value point.Value, op string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(LatestFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)

	switch op {
	case "lt", "lte":
		// Start at beginning of field values
	case "gt":
		// Start after the specified value
		kb.buf.Write(EncodeValue(value))
		kb.buf.WriteByte(Separator)
		kb.buf.WriteByte(0xFF)
	case "gte":
		// Start at the specified value (inclusive)
		kb.buf.Write(EncodeValue(value))
		kb.buf.WriteByte(Separator)
	}

	return kb.copyBytes()
}

// BuildLatestComparisonRangeEnd constructs a range end for _latest comparison queries.
func (kb *KeyBuilder) BuildLatestComparisonRangeEnd(namespace, fieldName string, value point.Value, op string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(LatestFieldName)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)

	switch op {
	case "lt":
		// End before the specified value
		kb.buf.Write(EncodeValue(value))
		kb.buf.WriteByte(Separator)
	case "lte":
		// End after all entries with this value
		kb.buf.Write(EncodeValue(value))
		kb.buf.WriteByte(Separator)
		kb.buf.WriteByte(0xFF)
	case "gt", "gte":
		// End at the end of the field's value space
		kb.buf.WriteByte(0xFF)
	}

	return kb.copyBytes()
}

func (kb *KeyBuilder) copyBytes() []byte {
	result := make([]byte, kb.buf.Len())
	copy(result, kb.buf.Bytes())
	return result
}

// BuildComparisonRangeStart constructs a range start key for comparison queries (lt, lte, gt, gte).
// For lt/lte: starts at the beginning of the field's value space.
// For gt/gte: starts at or after the specified value.
func (kb *KeyBuilder) BuildComparisonRangeStart(namespace, fieldName string, value point.Value, op string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)

	switch op {
	case "lt", "lte":
		// Start at beginning of field values (no value prefix needed)
		// The scan will include all values from the start
	case "gt":
		// Start after the specified value (value + separator + 0xFF to skip past all entries with this value)
		kb.buf.Write(EncodeValue(value))
		kb.buf.WriteByte(Separator)
		kb.buf.WriteByte(0xFF)
	case "gte":
		// Start at the specified value (inclusive)
		kb.buf.Write(EncodeValue(value))
		kb.buf.WriteByte(Separator)
	}

	return kb.copyBytes()
}

// BuildComparisonRangeEnd constructs a range end key for comparison queries (lt, lte, gt, gte).
// For lt: ends before the specified value.
// For lte: ends after all entries with the specified value.
// For gt/gte: ends at the end of the field's value space.
func (kb *KeyBuilder) BuildComparisonRangeEnd(namespace, fieldName string, value point.Value, op string) []byte {
	kb.mu.Lock()
	defer kb.mu.Unlock()
	kb.buf.Reset()
	kb.buf.WriteString(namespace)
	kb.buf.WriteByte(Separator)
	kb.buf.WriteString(fieldName)
	kb.buf.WriteByte(Separator)

	switch op {
	case "lt":
		// End before the specified value (exclusive)
		kb.buf.Write(EncodeValue(value))
		kb.buf.WriteByte(Separator)
	case "lte":
		// End after all entries with this value (inclusive)
		kb.buf.Write(EncodeValue(value))
		kb.buf.WriteByte(Separator)
		kb.buf.WriteByte(0xFF)
	case "gt", "gte":
		// End at the end of the field's value space
		kb.buf.WriteByte(0xFF)
	}

	return kb.copyBytes()
}

// EncodeValue encodes a Value to bytes for use in index keys.
func EncodeValue(v point.Value) []byte {
	switch v.Kind {
	case point.KindInt:
		return encoding.EncodeInt64(v.I)
	case point.KindFloat:
		return encoding.EncodeFloat64(v.F)
	case point.KindBool:
		return encoding.EncodeBool(v.B)
	case point.KindString:
		return encoding.EncodeString(v.S)
	default:
		return nil
	}
}

// BuildIndexKeys builds all index keys for a value, handling array explosion.
func BuildIndexKeys(namespace, fieldName string, value point.Value, timestamp int64, table string) [][]byte {
	kb := NewKeyBuilder()

	return [][]byte{kb.BuildKey(namespace, fieldName, value, timestamp, table)}
}

// BuildLatestIndexKeys builds all _latest index keys for a value, handling array explosion.
func BuildLatestIndexKeys(namespace, fieldName string, value point.Value, table string) [][]byte {
	kb := NewKeyBuilder()

	return [][]byte{kb.BuildLatestKey(namespace, fieldName, value, table)}
}

// ParseIndexKey extracts components from an index key.
// Returns namespace, fieldName, timestamp, table.
func ParseIndexKey(key []byte) (namespace, fieldName string, timestamp int64, table string) {
	parts := bytes.SplitN(key, []byte{Separator}, 3)
	if len(parts) < 3 {
		return
	}
	// Values and timestamps may contain the separator byte. Series IDs are
	// separator-free, so locate the suffix and read the fixed-width timestamp.
	tail := parts[2]
	idSeparator := bytes.LastIndexByte(tail, Separator)
	if idSeparator < 9 || tail[idSeparator-9] != Separator {
		return
	}
	namespace = string(parts[0])
	fieldName = string(parts[1])
	timestamp = encoding.DecodeTimestamp(tail[idSeparator-8 : idSeparator])
	table = string(tail[idSeparator+1:])
	return
}

// ParseAllIndexKey extracts components from an _all index key.
// Returns namespace, timestamp, table.
func ParseAllIndexKey(key []byte) (namespace string, timestamp int64, table string) {
	parts := bytes.SplitN(key, []byte{Separator}, 3)
	if len(parts) < 3 || len(parts[2]) < 9 || parts[2][8] != Separator {
		return
	}

	namespace = string(parts[0])
	// parts[1] is "_all"
	timestamp = encoding.DecodeTimestamp(parts[2][:8])
	table = string(parts[2][9:])
	return
}

// ParseBySeriesIndexKey extracts components from a _by_series index key.
// Format: {namespace}/_by_series/{table}/{timestamp_8_bytes}
// Returns namespace, table, timestamp.
func ParseBySeriesIndexKey(key []byte) (namespace, table string, timestamp int64) {
	parts := bytes.SplitN(key, []byte{Separator}, 4)
	if len(parts) < 4 {
		return
	}

	namespace = string(parts[0])
	// parts[1] is "_by_series"
	table = string(parts[2])
	if len(parts[3]) == 8 {
		timestamp = encoding.DecodeTimestamp(parts[3])
	}
	return
}

// ParseLatestIndexKey extracts components from a _latest index key.
// Format: {namespace}/_latest/{field_name}/{encoded_value}/{table}
// Returns namespace, fieldName, table.
func ParseLatestIndexKey(key []byte) (namespace, fieldName, table string) {
	parts := bytes.SplitN(key, []byte{Separator}, 4)
	if len(parts) < 4 {
		return
	}
	idSeparator := bytes.LastIndexByte(parts[3], Separator)
	if idSeparator < 0 {
		return
	}

	namespace = string(parts[0])
	// parts[1] is "_latest"
	fieldName = string(parts[2])
	// The encoded value may itself contain separator bytes.
	table = string(parts[3][idSeparator+1:])
	return
}

// ParseLatestAllIndexKey extracts components from a _latest_all index key.
// Format: {namespace}/_latest_all/{table}
// Returns namespace, table.
func ParseLatestAllIndexKey(key []byte) (namespace, table string) {
	parts := bytes.SplitN(key, []byte{Separator}, 3)
	if len(parts) < 3 {
		return
	}

	namespace = string(parts[0])
	// parts[1] is "_latest_all"
	table = string(parts[2])
	return
}
