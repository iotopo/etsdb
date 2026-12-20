package engine

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"iter"
	"strings"

	"github.com/dgraph-io/badger/v4"
)

// TableOrder selects lexical ordering for table listing.
type TableOrder string

const (
	TableOrderAsc  TableOrder = "asc"
	TableOrderDesc TableOrder = "desc"
)

const (
	defaultTablePageSize = 100
	maxTablePageSize     = 1000
	tableScanBudget      = 10000
)

// TableListOptions controls a bounded table listing. Cursor is an opaque value
// returned by ListTablesPage and is scoped to this database and these filters.
type TableListOptions struct {
	Prefix   string
	Contains string
	Order    TableOrder
	Limit    int
	Cursor   string
}

// TableListPage contains one page of table names. Next is empty at end of scan.
// A page can contain fewer than Limit results, or no results, when a selective
// Contains filter reaches the per-call scan budget.
type TableListPage struct {
	Tables []string `json:"tables"`
	Next   string   `json:"next,omitempty"`
}

type tableListCursor struct {
	Version  int        `json:"v"`
	Database string     `json:"db"`
	Prefix   string     `json:"prefix"`
	Contains string     `json:"contains"`
	Order    TableOrder `json:"order"`
	Last     string     `json:"last"`
}

func normalizeTableListOptions(opts TableListOptions) (TableListOptions, error) {
	if opts.Order == "" {
		opts.Order = TableOrderAsc
	}
	if opts.Order != TableOrderAsc && opts.Order != TableOrderDesc {
		return opts, invalidArgumentf("table order must be asc or desc")
	}
	if opts.Limit == 0 {
		opts.Limit = defaultTablePageSize
	}
	if opts.Limit < 1 || opts.Limit > maxTablePageSize {
		return opts, invalidArgumentf("table limit must be between 1 and %d", maxTablePageSize)
	}
	return opts, nil
}

func encodeTableListCursor(c tableListCursor) string {
	c.Last = hex.EncodeToString([]byte(c.Last))
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeTableListCursor(raw string, opts TableListOptions, database string) (tableListCursor, error) {
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return tableListCursor{}, invalidArgumentf("invalid table cursor")
	}
	var c tableListCursor
	if err = json.Unmarshal(b, &c); err != nil || c.Version != 1 || c.Database != database ||
		c.Prefix != opts.Prefix || c.Contains != opts.Contains || c.Order != opts.Order || c.Last == "" {
		return tableListCursor{}, invalidArgumentf("invalid cursor or mismatched database, filters or order")
	}
	last, err := hex.DecodeString(c.Last)
	if err != nil || len(last) == 0 || !strings.HasPrefix(string(last), opts.Prefix) {
		return tableListCursor{}, invalidArgumentf("invalid cursor position")
	}
	c.Last = string(last)
	return c, nil
}

// ListTablesPage returns one bounded page, scanning the persisted ordered table
// metadata directly. Each call uses a short read transaction; pages do not
// share a snapshot and concurrent table changes can affect later pages.
func (s *Database) ListTablesPage(ctx context.Context, opts TableListOptions) (page TableListPage, err error) {
	if err = s.check(ctx); err != nil {
		return page, err
	}
	opts, err = normalizeTableListOptions(opts)
	if err != nil {
		return page, err
	}
	cursor := tableListCursor{}
	if opts.Cursor != "" {
		cursor, err = decodeTableListCursor(opts.Cursor, opts, s.InstanceID())
		if err != nil {
			return page, err
		}
	}
	page.Tables = make([]string, 0, opts.Limit)
	lastScanned := cursor.Last
	var more bool
	prefix := []byte(tableKey(opts.Prefix))
	iterOpts := badger.DefaultIteratorOptions
	iterOpts.Prefix = prefix
	iterOpts.Reverse = opts.Order == TableOrderDesc
	err = s.state.meta.view(ctx, func(tx *namespaceTxn) error {
		it := tx.NewIterator(iterOpts)
		defer it.Close()
		if cursor.Last == "" {
			if opts.Order == TableOrderDesc {
				it.Seek(prefixEnd(prefix))
			} else {
				it.Seek(prefix)
			}
		} else {
			it.Seek([]byte(tableKey(cursor.Last)))
		}
		scanned := 0
		for it.ValidForPrefix(prefix) && scanned < tableScanBudget && len(page.Tables) < opts.Limit {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := string(it.Item().Key())
			nameHex := strings.TrimPrefix(key, "catalog/table/")
			decoded, err := hex.DecodeString(nameHex)
			if err != nil {
				return ErrInvalidDatabase
			}
			name := string(decoded)
			if cursor.Last != "" && ((opts.Order == TableOrderAsc && name <= cursor.Last) || (opts.Order == TableOrderDesc && name >= cursor.Last)) {
				it.Next()
				continue
			}
			lastScanned = name
			scanned++
			var record tableRecord
			if err := it.Item().Value(func(b []byte) error { return json.Unmarshal(b, &record) }); err != nil {
				return err
			}
			if record.Name != name || record.ID == "" {
				return ErrInvalidDatabase
			}
			if record.State == "active" && strings.Contains(name, opts.Contains) {
				page.Tables = append(page.Tables, name)
			}
			it.Next()
		}
		more = it.ValidForPrefix(prefix)
		return nil
	})
	if err != nil {
		return TableListPage{}, err
	}
	if more && lastScanned != "" {
		page.Next = encodeTableListCursor(tableListCursor{
			Version: 1, Database: s.InstanceID(), Prefix: opts.Prefix,
			Contains: opts.Contains, Order: opts.Order, Last: lastScanned,
		})
	}
	return page, nil
}

// IterTables returns a Go 1.23 range-over-function iterator. Listing errors
// are yielded once with an empty name. Returning false from the loop body stops
// iteration and releases all page resources immediately.
func (s *Database) IterTables(ctx context.Context, opts TableListOptions) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		for {
			page, err := s.ListTablesPage(ctx, opts)
			if err != nil {
				yield("", err)
				return
			}
			for _, name := range page.Tables {
				if !yield(name, nil) {
					return
				}
			}
			if page.Next == "" {
				return
			}
			opts.Cursor = page.Next
		}
	}
}
