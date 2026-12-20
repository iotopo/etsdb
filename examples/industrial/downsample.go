package main

import (
	"context"
	"time"

	"github.com/iotopo/etsdb"
)

// queryDownsample prepares shared columns and streams one completed window at a time.
func queryDownsample(ctx context.Context, db etsdb.Database, deviceID, metric string, from, to time.Time, step time.Duration) (*etsdb.Result, error) {
	return db.Query(ctx, &etsdb.Query{
		Interval: step,
		Fields: []etsdb.QueryField{
			{Name: "value", Aggregate: etsdb.AggregateAvg, Alias: "avg"},
			{Name: "value", Aggregate: etsdb.AggregateMin, Alias: "min"},
			{Name: "value", Aggregate: etsdb.AggregateMax, Alias: "max"},
			{Name: "value", Aggregate: etsdb.AggregateFirst, Alias: "first"},
			{Name: "value", Aggregate: etsdb.AggregateLast, Alias: "last"},
			{Name: "value", Aggregate: etsdb.AggregateCount, Alias: "count"},
		},
		Fill:  etsdb.FillNull,
		Table: "readings",
		Since: new(from), Until: new(to),
		Tags: map[string]string{"device_id": deviceID, "metric": metric, "quality": "good"},
	})
}
