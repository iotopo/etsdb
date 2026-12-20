//go:build !windows

package engine

import "time"

var storeProbeOrigin = time.Now()

func storeProbeNow() int64 { return time.Since(storeProbeOrigin).Nanoseconds() }
