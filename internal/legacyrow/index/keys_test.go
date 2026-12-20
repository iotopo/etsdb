package index

import (
	"testing"

	"github.com/iotopo/etsdb/point"
)

func TestParseKeysWithSeparatorBytes(t *testing.T) {
	// Timestamp and indexed values deliberately contain the '/' byte.
	const timestamp int64 = 0x182f010203040506
	const id = "pump-001.temperature"
	kb := NewKeyBuilder()
	namespace, gotTimestamp, gotID := ParseAllIndexKey(kb.BuildAllKey("sensor", timestamp, id))
	if namespace != "sensor" || gotTimestamp != timestamp || gotID != id {
		t.Fatalf("all key: type=%q timestamp=%x id=%q", namespace, gotTimestamp, gotID)
	}
	for _, value := range []point.Value{point.NewInt(47), point.NewString("factory/line-A")} {
		namespace, field, gotTimestamp, gotID := ParseIndexKey(kb.BuildKey("sensor", "value", value, timestamp, id))
		if namespace != "sensor" || field != "value" || gotTimestamp != timestamp || gotID != id {
			t.Fatalf("field key: type=%q field=%q timestamp=%x id=%q", namespace, field, gotTimestamp, gotID)
		}
		namespace, field, gotID = ParseLatestIndexKey(kb.BuildLatestKey("sensor", "value", value, id))
		if namespace != "sensor" || field != "value" || gotID != id {
			t.Fatalf("latest key: type=%q field=%q id=%q", namespace, field, gotID)
		}
	}
}
