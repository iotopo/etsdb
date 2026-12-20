package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/iotopo/etsdb/point"
)

type seriesMeta struct {
	TableID string
	Table   string
	Tags    map[string]string
	Key     string
}

func part(s string) string            { return hex.EncodeToString([]byte(s)) }
func seriesPrefix() string            { return "series/" }
func tagPrefix(k, v string) string    { return "tag/" + part(k) + "/" + part(v) + "/" }
func tablePrefix(table string) string { return "table/" + part(table) + "/" }
func metadataKey(sid string) string   { return "meta/" + sid }
func identifyID(table, tableID string, tags map[string]string) seriesMeta {
	b, _ := json.Marshal([]any{tableID, tagsOrEmpty(tags)})
	h := sha256.Sum256(b)
	return seriesMeta{TableID: tableID, Table: table, Tags: maps.Clone(tags), Key: hex.EncodeToString(h[:])}
}
func tagsOrEmpty(tags map[string]string) map[string]string {
	if tags == nil {
		return map[string]string{}
	}
	return tags
}
func matchesTags(tags, want map[string]string) bool {
	for k, v := range want {
		if got, ok := tags[k]; !ok || got != v {
			return false
		}
	}
	return true
}
func (s *Database) loadSeries(sid string) (seriesMeta, error) {
	b, err := s.kv.Get(metadataKey(sid))
	if err != nil {
		return seriesMeta{}, err
	}
	var m seriesMeta
	err = json.Unmarshal(b, &m)
	return m, err
}

// selectSeries scans one posting list, verifies the remaining AND predicates
// against series metadata, and never reads samples from excluded series.
func (s *Database) selectSeries(ctx context.Context, q *Query) ([]seriesMeta, error) {
	if err := s.check(ctx); err != nil {
		return nil, err
	}
	return s.selectSeriesChecked(ctx, q)
}

// selectSeriesForDelete is the only selection path allowed through the sample
// deletion access barrier. Delete itself holds exclusive change admission and
// uses this helper while ordinary readers remain blocked.
func (s *Database) selectSeriesForDelete(ctx context.Context, q *Query) ([]seriesMeta, error) {
	if err := s.checkBase(ctx); err != nil {
		return nil, err
	}
	return s.selectSeriesChecked(ctx, q)
}

func (s *Database) selectSeriesChecked(ctx context.Context, q *Query) ([]seriesMeta, error) {
	if q.tableID == "" {
		cp := *q
		cp.tableID = s.state.resolveTable(q.Table)
		q = &cp
	}
	if q.SeriesID != "" {
		m, err := s.loadSeries(q.SeriesID)
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if (q.Table == "" || q.Table == m.Table) && m.TableID == q.tableID && matchesTags(m.Tags, q.Tags) {
			return []seriesMeta{m}, nil
		}
		return nil, nil
	}
	prefix := seriesPrefix()
	if len(q.Tags) > 0 {
		keys := make([]string, 0, len(q.Tags))
		for k := range q.Tags {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		prefix = tagPrefix(q.tableID+"/"+keys[0], q.Tags[keys[0]])
	} else if q.Table != "" {
		prefix = tablePrefix(q.tableID)
	}
	var result []seriesMeta
	var after []byte
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		page, err := s.indexStore.ScanPrefixPage(ctx, []byte(prefix), after, queryPageSize)
		if err != nil {
			return nil, err
		}
		for _, key := range page {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			m, err := s.loadSeries(strings.TrimPrefix(string(key), prefix))
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return nil, err
			}
			if (q.Table == "" || q.Table == m.Table) && m.TableID == q.tableID && matchesTags(m.Tags, q.Tags) {
				result = append(result, m)
			}
		}
		if len(page) < queryPageSize {
			break
		}
		after = page[len(page)-1]
	}
	return result, nil
}
func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 255 {
			end[i]++
			return end[:i+1]
		}
	}
	return []byte{255}
}

// Get returns the latest sample across matching series in a table. Supply exact tags
// to select one series; omitting tags considers all tag combinations.
func (s *Database) Get(ctx context.Context, id string, tags ...map[string]string) (*point.Point, error) {
	return s.observedGet(ctx, 4, id, nil, tags...)
}

// GetAt returns the latest matching sample at or before at.
func (s *Database) GetAt(ctx context.Context, id string, at time.Time, tags ...map[string]string) (*point.Point, error) {
	return s.observedGet(ctx, 5, id, &at, tags...)
}
func (s *Database) getAt(ctx context.Context, id string, at *time.Time, tags ...map[string]string) (*point.Point, error) {
	q := &Query{Table: id, Reverse: true, Limit: 1}
	if len(tags) > 1 {
		return nil, invalidArgumentf("expected at most one exact tag set")
	}
	if len(tags) == 1 {
		q.SeriesID = identifyID(id, s.state.resolveTable(id), tags[0]).Key
	}
	if at != nil {
		tick, err := s.clock.checked(*at)
		if err != nil {
			return nil, err
		}
		// Include the requested timestamp by ending at the next stored tick.
		if tick != math.MaxInt64 {
			q.Until = new(s.clock.decode(tick + 1))
		}
	}
	for e, err := range s.pointIter(ctx, q) {
		if e != nil && err == nil {
			s.localizePoint(e)
		}
		return e, err
	}
	return nil, ErrNotFound
}

func (s *Database) observedGet(ctx context.Context, op int, id string, at *time.Time, tags ...map[string]string) (p *point.Point, err error) {
	counters := s.operation(op)
	start := time.Now()
	for _, c := range counters {
		c.requests.Add(1)
		c.active.Add(1)
	}
	defer func() {
		var n uint64
		if p != nil {
			n = 1
		}
		finishRead(counters, start, err, n)
	}()
	return s.getAt(ctx, id, at, tags...)
}
