package engine

import (
	"context"
	"time"

	"github.com/iotopo/etsdb/point"
)

// Query returns matching samples after Offset, subject to Limit. A positive Interval returns
// aggregate points using fixed windows. With Interval zero, aggregate fields produce one result
// over the complete selected range, while fields without aggregates return raw records.
type Query struct {
	readFields          []FieldSchema
	tableID             string
	countRows           bool
	fillValue           *point.Value      // Private, validated scalar shared by internal query copies.
	wholeRangeAggregate bool              // Private marker for Interval == 0 aggregate execution.
	wholeRangeEmpty     bool              // Private marker set when an unbounded aggregate has no inputs.
	medianBudget        *medianBudget     // Private, shared by all median cursors in this query.
	MaxMedianSamples    int64             // Maximum numeric samples retained by median aggregates; zero selects the default.
	Interval            time.Duration     // Fixed aggregation window; zero aggregates the complete selected range when Fields specify Aggregate.
	Fields              []QueryField      // Ordered field selection; Aggregate is required for interval and whole-range aggregates.
	Fill                FillMode          // Aggregation gap filling; zero defaults to FillNone.
	FillValue           any               // Native integer, float or json.Number for FillNumber; nil means unset.
	Table               string            // Required table name.
	Tags                map[string]string // Exact AND predicates on series tags.
	SeriesID            string            // Optional exact series selector.
	Since               *time.Time        // Inclusive lower bound; nil means unbounded.
	Until               *time.Time        // Exclusive upper bound; nil means unbounded.
	Limit               int64             // Maximum returned rows across series; zero means unlimited.
	Offset              int64             // Rows to skip across series before applying Limit; must be nonnegative.
	Reverse             bool              // If true, return results in reverse chronological order (newest first)
}

// Aggregate selects a statistic for a numeric field within a time window.
type Aggregate string

const (
	AggregateAvg    Aggregate = "avg"
	AggregateMin    Aggregate = "min"
	AggregateMax    Aggregate = "max"
	AggregateFirst  Aggregate = "first"
	AggregateLast   Aggregate = "last"
	AggregateSum    Aggregate = "sum"
	AggregateCount  Aggregate = "count"
	AggregateSpread Aggregate = "spread"
	AggregateStddev Aggregate = "stddev"
	AggregateMedian Aggregate = "median"
)

// Transform selects a row-to-row numeric transformation.
type Transform string

const (
	TransformDiff                  Transform = "diff"
	TransformDerivative            Transform = "derivative"
	TransformNonNegativeDiff       Transform = "non_negative_diff"
	TransformNonNegativeDerivative Transform = "non_negative_derivative"
)

// These protocol spellings are also used in default output column names.
const (
	aggregateMean                  Aggregate = "mean"
	transformDifference            Transform = "difference"
	transformNonNegativeDifference Transform = "non_negative_difference"
)

// TransformOptions describes an optional field transformation. A zero Unit uses
// one second for raw points and the query interval for aggregated points.
type TransformOptions struct {
	Function Transform     `json:"function"`
	Unit     time.Duration `json:"-"`
}

// QueryField defines an output column. Alias defaults to Name + "_" + Aggregate
// for aggregates, or Name for raw fields. Field names are literal.
type QueryField struct {
	Name      string            `json:"name"`
	Aggregate Aggregate         `json:"aggregate"`
	Alias     string            `json:"alias,omitempty"`
	Transform *TransformOptions `json:"transform,omitempty"`
}

// queryPoints collects pointIter into a slice of points. For table-shaped
// results use Query; for bounded-memory point reads use pointIter.
func (s *Database) queryPoints(q *Query) ([]*point.Point, error) {
	var rows []*point.Point
	for row, err := range s.pointIter(context.Background(), q) {
		if err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// PinQueryTable returns a query copy and its table identity for cursor scoping.
// If the table is absent, the pinned query returns no rows even if it is later created.
func PinQueryTable(db *Database, q *Query) (*Query, string) {
	query := *q
	query.tableID = db.state.resolveTable(q.Table)
	if query.tableID == "" {
		query.tableID = "missing"
	}
	return &query, query.tableID
}
