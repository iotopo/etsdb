package engine

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/dgraph-io/badger/v4"
)

// namespaceDB is a key-space view, never an engine or transaction clock owner.
type namespaceDB struct {
	engine   *badgerDB
	prefix   []byte
	database *Database
}
type namespaceTxn struct {
	raw    *badger.Txn
	prefix []byte
}
type namespaceItem struct {
	*badger.Item
	prefix []byte
	key    []byte
}
type namespaceIterator struct {
	raw     *badger.Iterator
	prefix  []byte
	reverse bool
	item    namespaceItem
}

func namespacePrefix(id uint64) []byte { return binary.BigEndian.AppendUint64([]byte{0x10}, id) }
func (t *namespaceTxn) key(k []byte) []byte {
	return namespaceKey(t.prefix, k)
}
func (t *namespaceTxn) Get(k []byte) (*namespaceItem, error) {
	i, e := t.raw.Get(t.key(k))
	if e != nil {
		return nil, e
	}
	return &namespaceItem{Item: i, prefix: t.prefix}, nil
}
func (t *namespaceTxn) Set(k, v []byte) error { return t.raw.Set(t.key(k), v) }
func (t *namespaceTxn) Delete(k []byte) error { return t.raw.Delete(t.key(k)) }
func (t *namespaceTxn) NewIterator(o badger.IteratorOptions) *namespaceIterator {
	o.Prefix = t.key(o.Prefix)
	return &namespaceIterator{raw: t.raw.NewIterator(o), prefix: t.prefix, reverse: o.Reverse}
}
func (i *namespaceItem) Key() []byte {
	if i.key == nil {
		i.key = decodeNamespaceKey(i.Item.Key()[len(i.prefix):])
	}
	return i.key
}
func (i *namespaceItem) KeyCopy(dst []byte) []byte { return append(dst, i.Key()...) }
func (i *namespaceIterator) Seek(k []byte) {
	i.item.key = nil
	i.raw.Seek(namespaceKey(i.prefix, k))
}
func (i *namespaceIterator) Rewind() {
	i.item.key = nil
	if i.reverse {
		i.raw.Seek(prefixEnd(i.prefix))
	} else {
		i.raw.Seek(i.prefix)
	}
}
func (i *namespaceIterator) Next() { i.item.key = nil; i.raw.Next() }
func (i *namespaceIterator) Valid() bool {
	return i.raw.Valid() && bytes.HasPrefix(i.raw.Item().Key(), i.prefix)
}
func (i *namespaceIterator) ValidForPrefix(p []byte) bool {
	return i.Valid() && bytes.HasPrefix(i.Item().Key(), p)
}
func (i *namespaceIterator) Item() *namespaceItem {
	i.item.Item = i.raw.Item()
	i.item.prefix = i.prefix
	return &i.item
}
func (i *namespaceIterator) Close() { i.raw.Close() }
func (d *namespaceDB) View(fn func(*namespaceTxn) error) error {
	return d.view(context.Background(), fn)
}
func (d *namespaceDB) checkAccess(ctx context.Context) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	if d.database != nil {
		// Internal transactions may finish admitted work or read replication metadata.
		// Business admission is checked by the public Database operation.
		if d.database.owner.businessBlocked.Load() {
			ctx = context.WithValue(ctx, replicationAccessKey{}, true)
		}
		if e := d.database.check(ctx); e != nil {
			return e
		}
	}
	return nil
}
func (d *namespaceDB) view(ctx context.Context, fn func(*namespaceTxn) error) error {
	if err := d.checkAccess(ctx); err != nil {
		return err
	}
	return d.engine.view(ctx, func(tx *badger.Txn) error { return fn(&namespaceTxn{tx, d.prefix}) })
}
func (d *namespaceDB) viewPinned(ctx context.Context, pin *badgerWindowPin, fn func(*namespaceTxn) error) error {
	if err := d.checkAccess(ctx); err != nil {
		return err
	}
	return pin.view(ctx, func(tx *badger.Txn) error { return fn(&namespaceTxn{tx, d.prefix}) })
}
func (d *namespaceDB) Update(fn func(*namespaceTxn) error) error {
	return d.update(context.Background(), fn)
}
func (d *namespaceDB) update(ctx context.Context, fn func(*namespaceTxn) error) error {
	return d.engine.update(ctx, func(tx *badger.Txn) error {
		if err := d.checkAccess(ctx); err != nil {
			return err
		}
		return fn(&namespaceTxn{tx, d.prefix})
	})
}

// Families are typed on disk. Remaining components are fixed-width ordered
// hexadecimal identifiers/times or hex-encoded user strings; separators never
// contain unescaped user input. The suffix order is identical to API scan order.
var namespaceFamilies = [...]string{"catalog/table/", "schema/", "series/", "tag/", "table/", "meta/", "w/", "q/", "d/", "p/", "b/", "j/", "x/", "time/", "dropped/"}

func namespaceFamily(k []byte) (byte, int) {
	if len(k) > 1 && k[1] == '/' {
		switch k[0] {
		case 'w':
			return 7, 2
		case 'q':
			return 8, 2
		case 'd':
			return 9, 2
		case 'p':
			return 10, 2
		case 'b':
			return 11, 2
		case 'j':
			return 12, 2
		case 'x':
			return 13, 2
		}
	}
	if n := bytes.IndexByte(k, '/'); n >= 0 {
		switch string(k[:n]) {
		case "schema":
			return 2, n + 1
		case "series":
			return 3, n + 1
		case "tag":
			return 4, n + 1
		case "table":
			return 5, n + 1
		case "meta":
			return 6, n + 1
		case "time":
			return 14, n + 1
		case "dropped":
			return 15, n + 1
		case "catalog":
			if bytes.HasPrefix(k, []byte("catalog/table/")) {
				return 1, len("catalog/table/")
			}
		}
	}
	return 255, 0
}
func namespaceKey(prefix, k []byte) []byte {
	if len(k) == 0 {
		return bytes.Clone(prefix)
	}
	family, skip := namespaceFamily(k)
	b := make([]byte, len(prefix)+1+len(k)-skip)
	copy(b, prefix)
	b[len(prefix)] = family
	copy(b[len(prefix)+1:], k[skip:])
	return b
}
func encodeNamespaceKey(k []byte) []byte { return namespaceKey(nil, k) }
func decodeNamespaceKey(k []byte) []byte {
	if len(k) == 0 {
		return nil
	}
	if k[0] == 255 {
		return k[1:]
	}
	i := int(k[0]) - 1
	if i >= 0 && i < len(namespaceFamilies) {
		return append([]byte(namespaceFamilies[i]), k[1:]...)
	}
	return k
}
