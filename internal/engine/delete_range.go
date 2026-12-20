package engine

import (
	"context"
	"time"
)

// DeleteOptions selects samples to hide. Nil time bounds are unbounded.
type DeleteOptions struct {
	Table        string
	Tags         map[string]string
	SeriesID     string
	Since, Until *time.Time
}

// Delete commits durable logical deletion without counting or rewriting samples.
// The deletion predicate is published atomically across the database.
// Later writes are visible. Existing window readers retain their captured view.
func (s *Database) Delete(ctx context.Context, opts DeleteOptions) error {
	if s.name == internalDatabaseName {
		return ErrSystemDatabase
	}
	leave, err := s.changes.enter(ctx, true)
	if err != nil {
		return err
	}
	defer leave()

	if e := ctx.Err(); e != nil {
		return e
	}
	if opts.Table == "" {
		return invalidArgumentf("table is required")
	}
	from, to, e := s.rawTimeBounds(opts.Since, opts.Until)
	if e != nil {
		return e
	}
	if from > to {
		return nil
	}
	id := s.state.resolveTable(opts.Table)
	if id == "" {
		return nil
	}
	if e := s.checkBase(ctx); e != nil {
		return e
	}
	if e := s.resumeSampleDelete(ctx); e != nil {
		return e
	}
	task := sampleDeleteTask{Options: opts, From: from, To: to, TableID: id}
	if e := s.db().update(ctx, func(tx *namespaceTxn) error { return putObject(tx, "_sample_delete_task", task) }); e != nil {
		return e
	}
	s.state.deletePending.Store(true)
	return s.resumeSampleDelete(ctx)
}
