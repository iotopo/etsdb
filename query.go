package etsdb

import (
	"github.com/iotopo/etsdb/internal/engine"
)

type (
	Query            = engine.Query
	QueryField       = engine.QueryField
	Result           = engine.Result
	Series           = engine.Series
	CollectedResult  = engine.CollectedResult
	CollectedSeries  = engine.CollectedSeries
	Aggregate        = engine.Aggregate
	FillMode         = engine.FillMode
	Transform        = engine.Transform
	TransformOptions = engine.TransformOptions
)

const (
	AggregateAvg                   = engine.AggregateAvg
	AggregateMin                   = engine.AggregateMin
	AggregateMax                   = engine.AggregateMax
	AggregateFirst                 = engine.AggregateFirst
	AggregateLast                  = engine.AggregateLast
	AggregateSum                   = engine.AggregateSum
	AggregateCount                 = engine.AggregateCount
	AggregateSpread                = engine.AggregateSpread
	AggregateStddev                = engine.AggregateStddev
	AggregateMedian                = engine.AggregateMedian
	FillNone                       = engine.FillNone
	FillNull                       = engine.FillNull
	FillNumber                     = engine.FillNumber
	FillPrevious                   = engine.FillPrevious
	FillLinear                     = engine.FillLinear
	TransformDiff                  = engine.TransformDiff
	TransformDerivative            = engine.TransformDerivative
	TransformNonNegativeDiff       = engine.TransformNonNegativeDiff
	TransformNonNegativeDerivative = engine.TransformNonNegativeDerivative
)
