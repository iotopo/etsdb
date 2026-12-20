package engine

import (
	"encoding/json"
	"fmt"
	"time"
	_ "time/tzdata" // Keep IANA zones available on Windows and minimal containers.
)

// Location has no JSON representation. Persist named locations by IANA name
// and fixed locations by both name and offset, including fixed locations whose
// name happens to match an IANA zone.
type persistedTimezone struct {
	Name   string
	Offset int  `json:",omitempty"`
	Fixed  bool `json:",omitempty"`
}

func persistTimezone(loc *time.Location) (persistedTimezone, error) {
	if loc == nil {
		loc = time.UTC
	}
	// Preserve the Local policy even if the runtime reports a concrete zone
	// name or the host currently uses a fixed offset such as UTC.
	if loc == time.Local {
		return persistedTimezone{Name: "Local"}, nil
	}
	at := time.Unix(0, 0).In(loc)
	start, end := at.ZoneBounds()
	if start.IsZero() && end.IsZero() {
		_, offset := at.Zone()
		return persistedTimezone{Name: loc.String(), Offset: offset, Fixed: true}, nil
	}
	if _, err := LoadTimezone(loc.String()); err != nil {
		return persistedTimezone{}, err
	}
	return persistedTimezone{Name: loc.String()}, nil
}

func (z persistedTimezone) location() (*time.Location, error) {
	if z.Fixed {
		if z.Name == "UTC" && z.Offset == 0 {
			return time.UTC, nil
		}
		return time.FixedZone(z.Name, z.Offset), nil
	}
	return LoadTimezone(z.Name)
}

type databaseOptionsJSON struct {
	Timezone          *persistedTimezone `json:",omitempty"`
	Precision         TimestampPrecision
	Retention         time.Duration
	CompressionWindow time.Duration
}

// MarshalJSON preserves timezone rules rather than encoding Location as {}.
func (o DatabaseOptions) MarshalJSON() ([]byte, error) {
	zone, err := persistTimezone(o.Timezone)
	if err != nil {
		return nil, err
	}
	wire := databaseOptionsJSON{Precision: o.Precision, Retention: o.Retention, CompressionWindow: o.CompressionWindow}
	if zone.Name != "UTC" || !zone.Fixed || zone.Offset != 0 {
		wire.Timezone = &zone
	}
	return json.Marshal(wire)
}

func (o *DatabaseOptions) UnmarshalJSON(body []byte) error {
	var wire databaseOptionsJSON
	if err := json.Unmarshal(body, &wire); err != nil {
		return err
	}
	loc := time.UTC
	if wire.Timezone != nil {
		var err error
		loc, err = wire.Timezone.location()
		if err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidDatabase, err)
		}
	}
	*o = DatabaseOptions{Timezone: loc, Precision: wire.Precision, Retention: wire.Retention, CompressionWindow: wire.CompressionWindow}
	return nil
}

// Location pointers reconstructed from metadata need not have the same address.
func databaseOptionsEqual(a, b DatabaseOptions) bool {
	az, ae := persistTimezone(a.Timezone)
	bz, be := persistTimezone(b.Timezone)
	a.Timezone, b.Timezone = nil, nil
	return ae == nil && be == nil && az == bz && a == b
}

// LoadTimezone resolves a database timezone. Local selects the current host's
// local timezone; an empty name selects UTC.
func LoadTimezone(name string) (*time.Location, error) {
	if name == "" {
		name = "UTC"
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("invalid timezone %q: %w", name, err)
	}
	return loc, nil
}
