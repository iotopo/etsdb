package engine

import (
	"container/list"
	"sync"

	"github.com/iotopo/etsdb/point"
)

// A database's column state survives handle eviction, but is replaced when the
// physical database is deleted and recreated. Revisions alone are not unique
// across those incarnations.
type columnCacheKey struct {
	database *columnState
	key      string
}
type cachedColumn struct {
	key    columnCacheKey
	values []point.Value
	bytes  int64
}
type columnCache struct {
	mu                    sync.Mutex
	lru                   list.List
	entries               map[columnCacheKey]*list.Element
	used, limit           int64
	hits, misses, decoded uint64
}

func (c *columnCache) get(database *columnState, key string) ([]point.Value, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[columnCacheKey{database, key}]
	if e == nil {
		c.misses++
		return nil, false
	}
	c.hits++
	c.lru.MoveToFront(e)
	return e.Value.(cachedColumn).values, true
}
func (c *columnCache) put(database *columnState, key string, values []point.Value) {
	cacheKey := columnCacheKey{database, key}
	cost := int64(len(key) + 8 + len(values)*80)
	for _, v := range values {
		cost += int64(len(v.S))
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if cost > c.limit || c.entries[cacheKey] != nil {
		return
	}
	if c.entries == nil {
		c.entries = map[columnCacheKey]*list.Element{}
	}
	for c.used+cost > c.limit {
		e := c.lru.Back()
		v := e.Value.(cachedColumn)
		delete(c.entries, v.key)
		c.used -= v.bytes
		c.lru.Remove(e)
	}
	c.entries[cacheKey] = c.lru.PushFront(cachedColumn{cacheKey, values, cost})
	c.used += cost
}

func (c *columnCache) removeDatabase(database *columnState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for e := c.lru.Back(); e != nil; {
		previous := e.Prev()
		v := e.Value.(cachedColumn)
		if v.key.database == database {
			delete(c.entries, v.key)
			c.used -= v.bytes
			c.lru.Remove(e)
		}
		e = previous
	}
}
