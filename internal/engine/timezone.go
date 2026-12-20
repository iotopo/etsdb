package engine

import (
	"time"

	"github.com/iotopo/etsdb/point"
)

// Location is used for query output and zone-less string parsing. Storage
// timestamps and explicit time.Time inputs continue to represent absolute time.
func (s *Database) Location() *time.Location {
	if s.location == nil {
		return time.UTC
	}
	return s.location
}

// ParseTime parses using a Go time layout. When the layout contains no zone,
// the database timezone supplies it. Nonexistent local times are rejected;
// explicit numeric offsets retain their meaning.
func (s *Database) ParseTime(layout, value string) (time.Time, error) {
	wall, err := time.ParseInLocation(layout, value, time.UTC)
	if err != nil {
		return time.Time{}, invalidArgumentf("invalid time: %w", err)
	}
	return s.parseWallTime(layout, value, wall)
}

func (s *Database) parseWallTime(layout, value string, wall time.Time) (time.Time, error) {
	t, err := time.ParseInLocation(layout, value, s.Location())
	if err != nil {
		return time.Time{}, invalidArgumentf("invalid time: %w", err)
	}
	// ParseInLocation can silently normalize a clock reading inside a zone's
	// forward transition. The UTC parse preserves the input's civil fields,
	// including layouts with optional padding or fractional seconds. Explicit
	// numeric offsets preserve those fields in both parses and remain valid.
	year, month, day := t.Date()
	wallYear, wallMonth, wallDay := wall.Date()
	hour, minute, second := t.Clock()
	wallHour, wallMinute, wallSecond := wall.Clock()
	if year != wallYear || month != wallMonth || day != wallDay || hour != wallHour || minute != wallMinute || second != wallSecond || t.Nanosecond() != wall.Nanosecond() {
		return time.Time{}, invalidArgumentf("time %q does not exist in timezone %s; provide an explicit numeric offset", value, s.Location())
	}
	return t, nil
}

// Rows and points own their value containers; changing a returned time's
// location must never modify decoded blocks in the shared column cache.
func (s *Database) localizeRow(row []point.Value) {
	for i := range row {
		if row[i].Kind == point.KindTime {
			row[i].T = row[i].T.In(s.Location())
		}
	}
}

func (s *Database) localizePoint(p *point.Point) {
	p.Timestamp = p.Timestamp.In(s.Location())
	for name, value := range p.Fields {
		if value.Kind == point.KindTime {
			value.T = value.T.In(s.Location())
			p.Fields[name] = value
		}
	}
}
